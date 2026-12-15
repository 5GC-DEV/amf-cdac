// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
//
// SPDX-License-Identifier: Apache-2.0
//

package context

import (
	"sort"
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
	prevSqn       int // last sqn actually processed; -1 = none yet
	// held          *NgapMsg // at most one out-of-order message buffered
	held      map[int]NgapMsg // changed: buffered out-of-order messages keyed by sqn
	heldTimer *time.Timer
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
			switch msg := msg.(type) {
			case NasMsg:
				tx.NasHandler(tx.AmfUe, msg)
			case NgapMsg:
				tx.NgapHandler(tx.AmfUe, msg)
			case SbiMsg:
				p_1, p_2, p_3, p_4 := tx.SbiHandler(msg.UeContextId, msg.ReqUri, msg.Msg)
				res := SbiResponseMsg{
					RespData:       p_1,
					LocationHeader: p_2,
					ProblemDetails: p_3,
					TransferErr:    p_4,
				}
				msg.Result <- res
			case ConfigMsg:
				tx.ConfigHandler(msg.Supi, msg.Sst, msg.Sd, msg.Msg)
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

// func (tx *EventChannel) SubmitNgapMessage(msg NgapMsg) {
// 	recvTime := time.Now()
// 	if msg.Sqn < 0 {
// 		t0 := time.Now()
// 		tx.Message <- msg
// 		tx.AmfUe.TxLog.Infof("DISPATCH-DONE (sqn<0) blockedFor=%v", time.Since(t0))
// 		return
// 	}

// 	var toSendNow []NgapMsg
// 	var decision string

// 	tx.seqMu.Lock()
// 	expected := (tx.prevSqn + 1) % sqnModulus
// 	prevSqnBefore := tx.prevSqn

// 	switch {
// 	case tx.prevSqn == -1 || msg.Sqn == expected:
// 		// In order (or very first message for this UE). Accept it and
// 		// advance prevSqn immediately.
// 		decision = "immediate"
// 		tx.prevSqn = msg.Sqn
// 		toSendNow = append(toSendNow, msg)

// 		// If we were already holding a message waiting on exactly this
// 		// gap, it's now unblocked — release it too, in order.
// 		if tx.held != nil {
// 			nextExpected := (tx.prevSqn + 1) % sqnModulus
// 			if tx.held.Sqn == nextExpected {
// 				if tx.heldTimer != nil {
// 					tx.heldTimer.Stop()
// 					tx.heldTimer = nil
// 				}
// 				toSendNow = append(toSendNow, *tx.held)
// 				tx.prevSqn = tx.held.Sqn
// 				tx.held = nil
// 			}
// 		}

// 	case tx.held != nil:
// 		// Out of order, and we're already holding a different
// 		// out-of-order message. This shouldn't normally happen with
// 		// only a single held slot; log it and let this one through
// 		// rather than silently dropping it.
// 		decision = "passthrough-collision"
// 		tx.AmfUe.TxLog.Warnf(
// 			"held buffer already occupied (held sqn=%d), passing sqn=%d through unordered",
// 			tx.held.Sqn, msg.Sqn)
// 		tx.prevSqn = msg.Sqn
// 		toSendNow = append(toSendNow, msg)

// 	default:
// 		// Out of order condition : buffer it and start the grace-period timer.
// 		decision = "held"
// 		heldCopy := msg
// 		tx.held = &heldCopy
// 		tx.heldTimer = time.AfterFunc(sqnGracePeriod, func() {
// 			tx.releaseHeldAfterTimeout(heldCopy.Sqn)
// 		})
// 	}
// 	tx.AmfUe.TxLog.Debugf("SUBMIT sqn=%d prevSqnBefore=%d expected=%d decision=%s time=%s", msg.Sqn, prevSqnBefore, expected, decision, recvTime.Format(time.RFC3339Nano))

// 	sendStart := time.Now()
// 	for _, m := range toSendNow {
// 		tx.AmfUe.TxLog.Debugf("DISPATCH-TO-CHANNEL sqn=%d time=%s", m.Sqn, sendStart.Format(time.RFC3339Nano))
// 		tx.Message <- m
// 		tx.AmfUe.TxLog.Debugf("DISPATCH-DONE sqn=%d blockedFor=%v", m.Sqn, time.Since(sendStart))
// 	}
// 	tx.seqMu.Unlock()
// }

func (tx *EventChannel) SubmitNgapMessage(msg NgapMsg) {
	if msg.Sqn < 0 {
		tx.AmfUe.TxLog.Infof("SEQ-BYPASS sqn=%d (no sqn, sent directly)", msg.Sqn)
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
	case msg.NewSecCtx:
		decision = "new-security-context"
		// release anything buffered for the old context, in sqn order, ahead of this message
		keys := make([]int, 0, len(tx.held))
		for k := range tx.held {
			keys = append(keys, k)
		}
		sort.Ints(keys)
		for _, k := range keys {
			out = append(out, tx.held[k])
			delete(tx.held, k)
		}
		if tx.heldTimer != nil {
			tx.heldTimer.Stop()
			tx.heldTimer = nil
		}
		tx.prevSqn = msg.Sqn
		out = append(out, msg)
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
	tx.AmfUe.TxLog.Infof("SEQ-SUBMIT sqn=%d prevSqnBefore=%d prevSqnAfter=%d expected=%d dist=%d decision=%s heldBefore=%d heldAfter=%d",
		msg.Sqn, prevBefore, tx.prevSqn, expected, sqndist, decision, heldBefore, len(tx.held))
	for _, m := range out {
		tx.AmfUe.TxLog.Infof("SEQ-DISPATCH sqn=%d to channel (chanLen=%d)", m.Sqn, len(tx.Message))
		tx.Message <- m
	}
	tx.seqMu.Unlock()
}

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
		tx.AmfUe.TxLog.Infof("SEQ-DRAIN released held sqn=%d, prevSqn now %d", next, tx.prevSqn)
		out = append(out, m)
	}
	if len(tx.held) == 0 && tx.heldTimer != nil {
		tx.heldTimer.Stop()
		tx.heldTimer = nil
	}
	return out
}

func (tx *EventChannel) onTimeout() {
	tx.seqMu.Lock()
	tx.heldTimer = nil
	if len(tx.held) == 0 {
		tx.AmfUe.TxLog.Infof("SEQ-TIMEOUT fired but held is empty, nothing to do")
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
		tx.AmfUe.TxLog.Infof("SEQ-DISPATCH sqn=%d to channel (from timeout)", m.Sqn)
		tx.Message <- m
	}
	tx.seqMu.Unlock()
}

// func (tx *EventChannel) releaseHeldAfterTimeout(expectedSqn int) {
// 	fireTime := time.Now()
// 	tx.seqMu.Lock()
// 	var toSend *NgapMsg
// 	if tx.held != nil && tx.held.Sqn == expectedSqn {
// 		tx.AmfUe.TxLog.Infof("grace period expired waiting for predecessor of sqn=%d, processing out of order", expectedSqn)
// 		tx.AmfUe.TxLog.Infof("TIMEOUT-RELEASE sqn=%d prevSqnBefore=%d time=%s", expectedSqn, tx.prevSqn, fireTime.Format(time.RFC3339Nano))
// 		tx.prevSqn = tx.held.Sqn
// 		toSend = tx.held
// 		tx.held = nil
// 		tx.heldTimer = nil
// 	}
// 	tx.seqMu.Unlock()

// 	if toSend != nil {
// 		tx.Message <- *toSend
// 	}
// }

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
