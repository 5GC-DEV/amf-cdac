// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
//
// SPDX-License-Identifier: Apache-2.0
//

package context

import (
	"sync"
	"time"

	"github.com/omec-project/amf/logger"
)

const (
	sqnGracePeriod = 250 * time.Millisecond
	sqnModulus     = 256 // sqn is a single byte, wraps mod 256
)

type EventChannel struct {
	Message       chan interface{}
	Event         chan string
	AmfUe         *AmfUe
	NasHandler    func(*AmfUe, NasMsg)
	NgapHandler   func(*AmfUe, NgapMsg)
	SbiHandler    func(s1, s2 string, msg interface{}) (interface{}, string, interface{}, interface{})
	ConfigHandler func(s1, s2, s3 string, msg interface{})
	seqMu         sync.Mutex
	prevSqn       int             // last sqn actually processed; -1 = none yet
	held          map[int]NgapMsg // buffered out-of-order messages keyed by sqn
	heldTimer     *time.Timer
}

func (tx *EventChannel) UpdateNgapHandler(handler func(*AmfUe, NgapMsg)) {
	tx.AmfUe.TxLog.Infof("updated ngaphandler")
	tx.NgapHandler = handler
}

func (tx *EventChannel) UpdateNasHandler(handler func(*AmfUe, NasMsg)) {
	tx.AmfUe.TxLog.Infof("updated nashandler")
	tx.NasHandler = handler
}

func (tx *EventChannel) UpdateSbiHandler(handler func(s1, s2 string, msg interface{}) (interface{}, string, interface{}, interface{})) {
	if tx.AmfUe == nil {
		logger.ContextLog.Error("eventchannel is nil while updating Sbi handler")
		return
	} else {
		tx.AmfUe.TxLog.Infof("updated sbihandler")
		tx.SbiHandler = handler
	}
}

func (tx *EventChannel) UpdateConfigHandler(handler func(s1, s2, s3 string, msg interface{})) {
	tx.AmfUe.TxLog.Infof("updated confighandler")
	tx.ConfigHandler = handler
}

func (tx *EventChannel) Start() {
	for {
		select {
		case msg := <-tx.Message:
			recvAt := time.Now()
			switch msg := msg.(type) {
			case NasMsg:
				tx.AmfUe.TxLog.Infof("HANDLER-START type=NAS recvAt=%s", recvAt.Format(time.RFC3339Nano))
				tx.NasHandler(tx.AmfUe, msg)
				tx.AmfUe.TxLog.Infof("HANDLER-END type=NAS duration=%v", time.Since(recvAt))
			case NgapMsg:
				tx.AmfUe.TxLog.Infof("HANDLER-START type=NGAP recvAt=%s", recvAt.Format(time.RFC3339Nano))
				tx.NgapHandler(tx.AmfUe, msg)
				tx.AmfUe.TxLog.Infof("HANDLER-END type=NGAP duration=%v", time.Since(recvAt))
			case SbiMsg:
				tx.AmfUe.TxLog.Infof("HANDLER-START type=SBI reqUri=%s recvAt=%s", msg.ReqUri, recvAt.Format(time.RFC3339Nano))
				p_1, p_2, p_3, p_4 := tx.SbiHandler(msg.UeContextId, msg.ReqUri, msg.Msg)
				tx.AmfUe.TxLog.Infof("HANDLER-END type=SBI reqUri=%s duration=%v", msg.ReqUri, time.Since(recvAt))
				res := SbiResponseMsg{
					RespData:       p_1,
					LocationHeader: p_2,
					ProblemDetails: p_3,
					TransferErr:    p_4,
				}
				resultSendStart := time.Now()
				msg.Result <- res
				tx.AmfUe.TxLog.Infof("SBI-RESULT-SENT reqUri=%s blockedFor=%v", msg.ReqUri, time.Since(resultSendStart))
			case ConfigMsg:
				tx.AmfUe.TxLog.Infof("HANDLER-START type=CONFIG recvAt=%s", recvAt.Format(time.RFC3339Nano))
				tx.ConfigHandler(msg.Supi, msg.Sst, msg.Sd, msg.Msg)
				tx.AmfUe.TxLog.Infof("HANDLER-END type=CONFIG duration=%v", time.Since(recvAt))
			}
		case event := <-tx.Event:
			if event == "quit" {
				tx.AmfUe.TxLog.Infof("closed ue goroutine")
				return
			}
		}
	}
}

func (tx *EventChannel) SubmitMessage(msg interface{}) {
	tx.Message <- msg
}

// Handles incoming NGAP message sequencing based on SQN. Dispatches messages immediately when the expected SQN arrives,
// buffers out-of-order messages, identifies late messages, and handles new security contexts by releasing buffered
// messages before resetting the sequence.
func (tx *EventChannel) SubmitNgapMessage(msg NgapMsg) {
	if msg.Sqn < 0 {
		tx.AmfUe.TxLog.Debugf("SEQ-BYPASS sqn=%d (no sqn, sent directly)", msg.Sqn)
		tx.Message <- msg
		return
	}

	tx.seqMu.Lock()
	var out []NgapMsg
	expected := (tx.prevSqn + 1) % sqnModulus
	sqndist := (msg.Sqn - expected + sqnModulus) % sqnModulus
	decision := ""
	prevBefore := tx.prevSqn
	heldBefore := len(tx.held)

	switch {
	case sqndist == 0:
		decision = "immediate"
		tx.prevSqn = msg.Sqn
		out = append(out, msg)
		out = append(out, tx.drainLocked()...)
	case tx.prevSqn != -1 && sqndist > sqnModulus/2:
		decision = "late"
		// stale/late message: deliver, don't move prevSqn back
		out = append(out, msg)
	default:
		decision = "held"
		tx.held[msg.Sqn] = msg
		if tx.heldTimer == nil {
			tx.heldTimer = time.AfterFunc(sqnGracePeriod, tx.onTimeout)
		}
	}
	// tx.seqMu.Unlock()
	tx.AmfUe.TxLog.Debugf("SEQ-SUBMIT sqn=%d prevSqnBefore=%d prevSqnAfter=%d expected=%d dist=%d decision=%s heldBefore=%d heldAfter=%d",
		msg.Sqn, prevBefore, tx.prevSqn, expected, sqndist, decision, heldBefore, len(tx.held))
	for _, m := range out {
		tx.AmfUe.TxLog.Debugf("SEQ-DISPATCH sqn=%d to channel (chanLen=%d)", m.Sqn, len(tx.Message))
		tx.Message <- m
	}
	tx.seqMu.Unlock()
}

// Releases consecutively buffered messages in SQN order whenever the next expected SQN becomes available.
// Updates prevSqn and stops the timer when the buffer becomes empty.
func (tx *EventChannel) drainLocked() []NgapMsg {
	var out []NgapMsg
	for {
		next := (tx.prevSqn + 1) % sqnModulus
		m, ok := tx.held[next]
		if !ok {
			break
		}
		delete(tx.held, next)
		tx.prevSqn = next
		tx.AmfUe.TxLog.Debugf("SEQ-DRAIN released held sqn=%d, prevSqn now %d", next, tx.prevSqn)
		out = append(out, m)
	}
	if len(tx.held) == 0 && tx.heldTimer != nil {
		tx.heldTimer.Stop()
		tx.heldTimer = nil
	}
	return out
}

// Handles missing SQN messages after the grace period expires. Selects the buffered message closest to the
// expected SQN, dispatches it, and releases any subsequent consecutive messages. Restarts the timer if
// buffered messages remain.
func (tx *EventChannel) onTimeout() {
	tx.seqMu.Lock()
	tx.heldTimer = nil
	if len(tx.held) == 0 {
		tx.AmfUe.TxLog.Debugf("SEQ-TIMEOUT fired but held is empty, nothing to do")
		tx.seqMu.Unlock()
		return
	}
	// give up on the gap: take the buffered sqn closest after prevSqn
	best, bestDist := -1, sqnModulus
	for s := range tx.held {
		d := (s - tx.prevSqn - 1 + sqnModulus) % sqnModulus
		if d < bestDist {
			best, bestDist = s, d
		}
	}
	m := tx.held[best]
	delete(tx.held, best)
	tx.prevSqn = best
	out := append([]NgapMsg{m}, tx.drainLocked()...) // 4 follows 3 automatically
	if len(tx.held) > 0 {                            // another gap remains
		tx.heldTimer = time.AfterFunc(sqnGracePeriod, tx.onTimeout)
	}
	// tx.seqMu.Unlock()
	for _, m := range out {
		tx.AmfUe.TxLog.Debugf("SEQ-DISPATCH sqn=%d to channel (from timeout)", m.Sqn)
		tx.Message <- m
	}
	tx.seqMu.Unlock()
}

// Resets the SQN tracking state by clearing the previous SQN, discarding buffered messages, and stopping
// any pending timer. Used when starting a new security context.
func (tx *EventChannel) ResetSqn() {
	tx.seqMu.Lock()
	defer tx.seqMu.Unlock()

	tx.prevSqn = -1          // forget the old counter
	for k := range tx.held { // throw away anything buffered from the old session
		delete(tx.held, k)
	}
	if tx.heldTimer != nil { // cancel any pending grace-period timer
		tx.heldTimer.Stop()
		tx.heldTimer = nil
	}
}
