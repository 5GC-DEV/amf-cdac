// SPDX-FileCopyrightText: 2021 Open Networking Foundation <info@opennetworking.org>
// Copyright 2019 free5GC.org
//
// SPDX-License-Identifier: Apache-2.0
//

/*
 * AMF Statistics exposing to promethus
 *
 */

package metrics

import (
	"encoding/hex"
	"io"
	"net/http"
	"sync"
	"unicode/utf8"

	"github.com/5GC-DEV/nas-cdac/v2"
	"github.com/5GC-DEV/util-cdac/http2_util"
	"github.com/omec-project/amf/logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const labelSuci = "suci"
const labelAmfid = "amf_id"
const labelResult = "result"

// AmfStats captures AMF level stats
type AmfStats struct {
	ngapMsg              *prometheus.CounterVec
	gnbSessionProfile    *prometheus.GaugeVec
	ueReg                *prometheus.CounterVec
	ueDeregistered       *prometheus.CounterVec
	ueConnRelease        *prometheus.CounterVec
	ueConnReleaseTotal   prometheus.Counter
	gnbDisconnect        *prometheus.CounterVec
	gnbDisconnectTotal   prometheus.Counter
	ueAuthFail           *prometheus.CounterVec
	ueAuthFailTotal      prometheus.Counter
	pagingFail           *prometheus.CounterVec
	pagingFailTotal      prometheus.Counter
	xnHandoverFail       *prometheus.CounterVec
	xnHandoverFailTotal  prometheus.Counter
	n2HandoverFail       *prometheus.CounterVec
	n2HandoverFailTotal  prometheus.Counter
	nfNonReachable       *prometheus.CounterVec
	noOfUeConnect        *prometheus.GaugeVec
	noOfActiveSub        prometheus.Gauge
	noOfActiveGnb        prometheus.Gauge
	gnbConnect           prometheus.Counter
	authRequest          *prometheus.CounterVec
	authRequestTotal     prometheus.Counter
	coreSubscriber       *prometheus.CounterVec
	nfStatus             *prometheus.GaugeVec
	amfSvcStats          *prometheus.CounterVec
	dbWriteDropped       prometheus.Counter
	unknownSmContext     *prometheus.CounterVec
	ngapAssociations     prometheus.Gauge
	ngapLastMessage      prometheus.Gauge
	sbiDroppedHandshakes prometheus.CounterFunc
}

var amfStats *AmfStats

func initAmfStats() *AmfStats {
	return &AmfStats{
		ngapMsg: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ngap_messages_total",
			Help: "ngap interface counters",
		}, []string{"labelAmfid", "msg_type", "direction", "labelResult", "reason"}),

		gnbSessionProfile: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "gnb_session_profile",
			Help: "gNB session Profile",
		}, []string{"id", "ip", "state", "tac"}),

		ueReg: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "amf_ue_registrations_total",
			Help: "Counter of total UE Registrations",
		}, []string{"labelAmfid", "labelResult"}),

		ueDeregistered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "ue_deregistered_total",
			Help: "ue deregistration stats",
		}, []string{"labelAmfid", "msg_type", "direction", "labelResult"}),

		ueConnRelease: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "amf_ue_connection_release",
			Help: "count of ue release",
		}, []string{"labelAmfid", "ran_Ue_Ngap_Id", "direction", "labelResult"}),

		gnbDisconnect: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "amf_gnb_disconnected",
			Help: "gnb disconnection counters",
		}, []string{"id", "ip", "labelResult"}),

		ueAuthFail: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "amf_ue_authentication_fail",
			Help: "ue authentication fail counters ",
		}, []string{"labelAmfid", "labelSuci", "ausf_id", "labelResult"}),

		pagingFail: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "amf_ue_paging_failures",
			Help: "ue paging failure counters ",
		}, []string{"labelAmfid", "labelSuci", "labelResult"}),

		xnHandoverFail: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "amf_xn_handover_failures",
			Help: "xn handover failure counters",
		}, []string{"labelAmfid", "labelSuci", "target_gnbip", "labelResult"}),

		n2HandoverFail: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "amf_n2_handover_failures",
			Help: "n2 handover failure counters",
		}, []string{"labelAmfid", "labelSuci", "target_gnbip", "labelResult"}),

		nfNonReachable: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "nf_nonreachable_total",
			Help: "nf non reachable counters",
		}, []string{"labelAmfid", "nrf_uri", "labelResult"}),

		noOfUeConnect: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "ue_connected_total",
			Help: "UE connections total",
		}, []string{"id", "supi", "guti"}),

		noOfActiveSub: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "amf_active_subscribers",
			Help: "current number of active subscribers in the core",
		}),

		noOfActiveGnb: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "amf_active_gnb",
			Help: "current number of active gNB's in the core",
		}),

		gnbConnect: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "amf_gnb_connected_total",
			Help: "Counter of total gNB connections",
		}),

		authRequest: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "amf_auth_request",
			Help: "Counter of authentication request send",
		}, []string{"supi"}),

		ueConnReleaseTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "amf_ue_connection_release_total",
			Help: "Total count of ue release",
		}),

		authRequestTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "amf_auth_request_total",
			Help: "Total count of authentication request send",
		}),

		gnbDisconnectTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "amf_gnb_disconnected_total",
			Help: "Total count of gnb disconnection",
		}),

		ueAuthFailTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "amf_ue_authentication_fail_total",
			Help: "Total count of ue authentication failures",
		}),

		pagingFailTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "amf_ue_paging_failures_total",
			Help: "Total count of ue paging failures",
		}),

		xnHandoverFailTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "amf_xn_handover_failures_total",
			Help: "Total count of xn handover failures",
		}),

		n2HandoverFailTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "amf_n2_handover_failures_total",
			Help: "Total count of n2 handover failures",
		}),

		coreSubscriber: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "core_subscriber",
			Help: "Core subscriber information",
		}, []string{"imsi", "ip_addr", "state", "smf_ip", "dnn", "slice", "upf"}),

		nfStatus: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "nf_status",
			Help: "NF status up/down",
		}, []string{"Nfname", "nfType"}),

		amfSvcStats: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "amf_svc_stats",
			Help: "AMF service stats",
		}, []string{"amfid", "msgtype"}),

		dbWriteDropped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "amf_db_write_dropped_total",
			Help: "Total number of UE context DB writes dropped due to a full write queue.",
		}),

		ngapAssociations: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "amf_ngap_associations",
			Help: "Number of SCTP associations this AMF terminates itself. The listener is " +
				"started in either mode, so in a deployment whose gNBs connect to the SCTP " +
				"load balancer this AMF accepts none and the value stays zero: it counts " +
				"what this process terminates, not what it serves.",
		}),

		ngapLastMessage: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "amf_ngap_last_message_timestamp_seconds",
			Help: "Unix time of the last NGAP message this AMF received and decoded, or zero " +
				"if it has received none. It advances at intake, before the message is " +
				"handled, so a stalled handler behind a live intake still moves it. Exposed " +
				"as a timestamp rather than an age so that staleness is computed at query time.",
		}),

		unknownSmContext: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "amf_ngap_unknown_sm_context_total",
			Help: "PDU sessions named by a RAN message for which this AMF held no SM context. " +
				"Counted per session rather than per message, because one message can name " +
				"several and only some may be unresolvable. The label is 'message' rather " +
				"than 'msg_type' on purpose: it carries the specific NGAP message, where " +
				"ngap_messages_total's msg_type carries procedure names and cannot " +
				"distinguish a UEContextReleaseComplete from a UEContextReleaseRequest.",
		}, []string{"message"}),

		sbiDroppedHandshakes: prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "amf_sbi_dropped_handshake_probes_total",
			Help: "Connections to the SBI listener closed before completing the TLS " +
				"handshake, dropped from the error log as expected probe/health-check " +
				"noise rather than logged as a peer failure.",
		}, func() float64 { return float64(http2_util.DroppedHandshakeProbes()) }),
	}
}

func (ps *AmfStats) register() error {
	prometheus.Unregister(ps.ngapMsg)
	if err := prometheus.Register(ps.ngapMsg); err != nil {
		return err
	}
	prometheus.Unregister(ps.gnbSessionProfile)
	if err := prometheus.Register(ps.gnbSessionProfile); err != nil {
		return err
	}
	if err := prometheus.Register(ps.ueReg); err != nil {
		return err
	}
	if err := prometheus.Register(ps.ueDeregistered); err != nil {
		return err
	}
	if err := prometheus.Register(ps.ueConnRelease); err != nil {
		return err
	}
	if err := prometheus.Register(ps.gnbDisconnect); err != nil {
		return err
	}
	if err := prometheus.Register(ps.ueAuthFail); err != nil {
		return err
	}
	if err := prometheus.Register(ps.pagingFail); err != nil {
		return err
	}
	if err := prometheus.Register(ps.xnHandoverFail); err != nil {
		return err
	}
	if err := prometheus.Register(ps.n2HandoverFail); err != nil {
		return err
	}
	if err := prometheus.Register(ps.nfNonReachable); err != nil {
		return err
	}
	if err := prometheus.Register(ps.noOfUeConnect); err != nil {
		return err
	}
	if err := prometheus.Register(ps.noOfActiveSub); err != nil {
		return err
	}
	if err := prometheus.Register(ps.noOfActiveGnb); err != nil {
		return err
	}
	if err := prometheus.Register(ps.gnbConnect); err != nil {
		return err
	}
	if err := prometheus.Register(ps.authRequest); err != nil {
		return err
	}
	if err := prometheus.Register(ps.ueConnReleaseTotal); err != nil {
		return err
	}
	if err := prometheus.Register(ps.authRequestTotal); err != nil {
		return err
	}
	if err := prometheus.Register(ps.gnbDisconnectTotal); err != nil {
		return err
	}
	if err := prometheus.Register(ps.ueAuthFailTotal); err != nil {
		return err
	}
	if err := prometheus.Register(ps.pagingFailTotal); err != nil {
		return err
	}
	if err := prometheus.Register(ps.xnHandoverFailTotal); err != nil {
		return err
	}
	if err := prometheus.Register(ps.n2HandoverFailTotal); err != nil {
		return err
	}
	if err := prometheus.Register(ps.coreSubscriber); err != nil {
		return err
	}
	if err := prometheus.Register(ps.nfStatus); err != nil {
		return err
	}
	if err := prometheus.Register(ps.amfSvcStats); err != nil {
		return err
	}
	prometheus.Unregister(ps.dbWriteDropped)
	if err := prometheus.Register(ps.dbWriteDropped); err != nil {
		return err
	}
	prometheus.Unregister(ps.ngapAssociations)
	if err := prometheus.Register(ps.ngapAssociations); err != nil {
		return err
	}
	prometheus.Unregister(ps.ngapLastMessage)
	if err := prometheus.Register(ps.ngapLastMessage); err != nil {
		return err
	}
	prometheus.Unregister(ps.unknownSmContext)
	if err := prometheus.Register(ps.unknownSmContext); err != nil {
		return err
	}
	prometheus.Unregister(ps.sbiDroppedHandshakes)
	if err := prometheus.Register(ps.sbiDroppedHandshakes); err != nil {
		return err
	}
	return nil
}

func init() {
	amfStats = initAmfStats()

	if err := amfStats.register(); err != nil {
		logger.AppLog.Errorln("AMF Stats register failed", err)
	}
}

// HealthHandler answers a liveness probe from check, which reports whether the element
// can serve and why not when it cannot. The check is passed in rather than read from here,
// because the state it describes belongs to the NGAP layer and this package must stay
// importable from it.
func HealthHandler(check func() (bool, string)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		healthy, reason := check()

		body := "ok: " + reason + "\n"
		if !healthy {
			w.WriteHeader(http.StatusServiceUnavailable)
			body = "unhealthy: " + reason + "\n"
		}

		if _, err := io.WriteString(w, body); err != nil {
			logger.AppLog.Errorf("could not write health response: %v", err)
		}
	})
}

// RegisterHealth publishes the liveness endpoint on the same mux and port as /metrics, so
// no new listener is involved.
func RegisterHealth(check func() (bool, string)) {
	http.Handle("/healthz", HealthHandler(check))
}

// InitMetrics initialises AMF stats
func InitMetrics() {
	http.Handle("/metrics", promhttp.Handler())
	if err := http.ListenAndServe(":9089", nil); err != nil {
		logger.InitLog.Errorf("could not open metrics port: %v", err)
	}
}

// IncrementNgapMsgStats increments message level stats
func IncrementNgapMsgStats(amfID, msgType, direction, result, reason string) {
	amfID = sanitizeLabelValue(amfID)
	msgType = sanitizeLabelValue(msgType)
	direction = sanitizeLabelValue(direction)
	result = sanitizeLabelValue(result)
	reason = sanitizeLabelValue(reason)
	amfStats.ngapMsg.WithLabelValues(amfID, msgType, direction, result, reason).Inc()
}

// sanitizeLabelValue ensures a string is valid UTF-8 for use as Prometheus label value
func sanitizeLabelValue(s string) string {
	if utf8.ValidString(s) {
		return s
	}
	// If not valid UTF-8, convert to hex representation with prefix
	// to make it clear this is sanitized data
	return "hex:" + hex.EncodeToString([]byte(s))
}

// SetGnbSessProfileStats maintains Session profile info
func SetGnbSessProfileStats(id, ip, state, tac string, count uint64) {
	id = sanitizeLabelValue(id)
	ip = sanitizeLabelValue(ip)
	state = sanitizeLabelValue(state)
	tac = sanitizeLabelValue(tac)
	amfStats.gnbSessionProfile.WithLabelValues(id, ip, state, tac).Set(float64(count))
}

// IncrementUeRegStats increments registration level stats
func IncrementUeRegStats(amfID, result string) {
	amfStats.ueReg.WithLabelValues(amfID, result).Inc()
}

// IncrementUeDeregStats increments ue deregistration stats
func IncrementUeDeregStats(amfID, msgType, direction, result string) {
	amfStats.ueDeregistered.WithLabelValues(amfID, msgType, direction, result).Inc()
}

// IncrementUeConnRelStats increments ue connection release stats
func IncrementUeConnRelStats(amfID, ranUeNgapId, direction, result string) {
	amfStats.ueConnRelease.WithLabelValues(amfID, ranUeNgapId, direction, result).Inc()
}

// IncrementGnbDisconnStats increments gnb disconnection level stats
func IncrementGnbDisconnStats(id, ip, result string) {
	amfStats.gnbDisconnect.WithLabelValues(id, ip, result).Inc()
}

// IncrementUeAuthFailStats increments ue authentication failure level stats
func IncrementUeAuthFailStats(amfID, suci, ausfid, result string) {
	amfStats.ueAuthFail.WithLabelValues(amfID, suci, ausfid, result).Inc()
}

// IncrementUePagingFailStats increments ue paging failure level stats
func IncrementUePagingFailStats(amfID, suci, result string) {
	amfStats.pagingFail.WithLabelValues(amfID, suci, result).Inc()
}

// IncrementXnHandoverFailStats increments xn handover failure level stats
func IncrementXnHandoverFailStats(amfID, suci, gnbip, result string) {
	amfStats.xnHandoverFail.WithLabelValues(amfID, suci, gnbip, result).Inc()
}

// IncrementN2HandoverFailStats increments n2 handover failure level stats
func IncrementN2HandoverFailStats(amfID, suci, gnbip, result string) {
	amfStats.n2HandoverFail.WithLabelValues(amfID, suci, gnbip, result).Inc()
}

// IncrementNfNonReachableStats increments NF Non Reachable level stats
func IncrementNfNonReachableStats(amfID, nrfuri, result string) {
	amfStats.nfNonReachable.WithLabelValues(amfID, nrfuri, result).Inc()
}

// SetNoOfUeConnectionStats maintains total ue connections info
func SetNoOfUeConnectionStats(id, suci, guti string, count uint64) {
	amfStats.noOfUeConnect.WithLabelValues(id, suci, guti).Set(float64(count))
}

// SetNoOfActiveSubStats maintains total active subscribers info
func SetNoOfActiveSubStats(count uint64) {
	amfStats.noOfActiveSub.Set(float64(count))
}

// SetNoOfActiveGnbStats maintains total active gnb info
func SetNoOfActiveGnbStats(count uint64) {
	amfStats.noOfActiveGnb.Set(float64(count))
}

// IncrementGnbConnStats maintains gnb connection level stats
func IncrementGnbConnStats() {
	amfStats.gnbConnect.Inc()
}

// IncrementAuthReqStats maintains ue authentication level stats
func IncrementAuthReqStats(supi string) {
	amfStats.authRequest.WithLabelValues(supi).Inc()
}

// IncrementUeConnRelStatsTotal maintains total ue connection release stats
func IncrementUeConnRelStatsTotal() {
	amfStats.ueConnReleaseTotal.Inc()
}

// IncrementAuthReqStatsTotal maintains total ue auth request send stats
func IncrementAuthReqStatsTotal() {
	amfStats.authRequestTotal.Inc()
}

// IncrementGnbDisconnStatsTotal maintains total gnb disconnection stats
func IncrementGnbDisconnStatsTotal() {
	amfStats.gnbDisconnectTotal.Inc()
}

// IncrementUeAuthFailStatstotal maintains total ue authentication fail stats
func IncrementUeAuthFailStatstotal() {
	amfStats.ueAuthFailTotal.Inc()
}

// IncrementUeAuthFailStatstotal maintains total ue paging fail stats
func IncrementUePagingFailStatsTotal() {
	amfStats.pagingFailTotal.Inc()
}

// IncrementXnHandoverFailStatsTotal maintains total ue xn handover fail stats
func IncrementXnHandoverFailStatsTotal() {
	amfStats.xnHandoverFailTotal.Inc()
}

// IncrementN2HandoverFailStatsTotal maintains total ue n2 handover fail stats
func IncrementN2HandoverFailStatsTotal() {
	amfStats.n2HandoverFailTotal.Inc()
}

func InitStats(amfID string) {
	logger.InitLog.Info("Entering InitStats")
	amfStats.ueReg.WithLabelValues(amfID, "success").Add(0)
	amfStats.ueReg.WithLabelValues(amfID, "failure").Add(0)
	amfStats.ueDeregistered.WithLabelValues(amfID, string(nas.MsgTypeDeregistrationRequestUEOriginatingDeregistration), "out", "success").Add(0)
	amfStats.ngapMsg.WithLabelValues(amfID, "InitialUEMessage", "In", "", "").Add(0)
	amfStats.ueConnRelease.WithLabelValues(amfID, "", "In", "success").Add(0)
	amfStats.ueAuthFail.WithLabelValues(amfID, "", "", "success").Add(0)
	amfStats.pagingFail.WithLabelValues(amfID, "", "success").Add(0)
	amfStats.xnHandoverFail.WithLabelValues(amfID, "", "", "success").Add(0)
	amfStats.n2HandoverFail.WithLabelValues(amfID, "", "", "success").Add(0)
	amfStats.nfNonReachable.WithLabelValues(amfID, "", "success").Add(0)
	amfStats.gnbDisconnect.WithLabelValues("", "", "success").Add(0)
	amfStats.gnbConnect.Add(0)
	amfStats.authRequest.WithLabelValues("").Add(0)
	amfStats.ueConnReleaseTotal.Add(0)
	amfStats.authRequestTotal.Add(0)
	amfStats.gnbDisconnectTotal.Add(0)
	amfStats.ueAuthFailTotal.Add(0)
	amfStats.pagingFailTotal.Add(0)
	amfStats.xnHandoverFailTotal.Add(0)
	amfStats.n2HandoverFailTotal.Add(0)
}

var liveSubscriberStates = struct {
	sync.Mutex
	states map[string]string
}{states: make(map[string]string)}

// UpdateCoreSubscriber keeps the live subscriber series aligned with AMF UE state.
func UpdateCoreSubscriber(imsi, ipAddr, state, operation string) {
	const empty = ""
	liveSubscriberStates.Lock()
	defer liveSubscriberStates.Unlock()
	previous, exists := liveSubscriberStates.states[imsi]
	if exists {
		amfStats.coreSubscriber.DeleteLabelValues(imsi, ipAddr, previous, empty, empty, empty, empty)
	}
	if operation == "delete" {
		delete(liveSubscriberStates.states, imsi)
		return
	}
	amfStats.coreSubscriber.WithLabelValues(imsi, ipAddr, state, empty, empty, empty, empty).Inc()
	liveSubscriberStates.states[imsi] = state
}

// SetNfStatus updates the NF availability metric used by the SMO dashboard.
func SetNfStatus(name, nfType string, connected bool) {
	value := 0.0
	if connected {
		value = 1
	}
	amfStats.nfStatus.WithLabelValues(name, nfType).Set(value)
}

// IncrementAmfSvcStats increments AMF service message counters.
func IncrementAmfSvcStats(amfID, messageType string) {
	amfStats.amfSvcStats.WithLabelValues(amfID, messageType).Inc()
}

// DeleteGnbSessProfileStats removes one series rather than giving it a value. A gauge that is
// only ever Set holds its last sample once nothing writes it again, so a tracking area the gNB
// has stopped broadcasting cannot be corrected by writing zero from a loop that no longer
// visits it - the series has to go, because the condition it describes no longer exists.
func DeleteGnbSessProfileStats(id, ip, state, tac string) {
	id = sanitizeLabelValue(id)
	ip = sanitizeLabelValue(ip)
	state = sanitizeLabelValue(state)
	tac = sanitizeLabelValue(tac)
	amfStats.gnbSessionProfile.DeleteLabelValues(id, ip, state, tac)
}

// SetNgapAssociations records how many SCTP associations the AMF currently terminates.
// An AMF that has lost every association is indistinguishable from an idle one in its
// logs, which is what this makes visible from outside the pod.
func SetNgapAssociations(count int) {
	amfStats.ngapAssociations.Set(float64(count))
}

// SetNgapLastMessage records that an NGAP message has just been received and decoded.
// Paired with the association count, a timestamp that stops advancing while the count is
// non-zero is a different fault from the count going to zero, and the two are worth
// telling apart.
func SetNgapLastMessage() {
	amfStats.ngapLastMessage.SetToCurrentTime()
}

// IncrementUnknownSmContext counts one PDU session that a RAN message named and this AMF could
// not resolve to an SM context.
func IncrementUnknownSmContext(message string) {
	amfStats.unknownSmContext.WithLabelValues(sanitizeLabelValue(message)).Inc()
}

// IncrementDbWriteDropped increments the counter of UE context writes dropped
// because the async write queue was full.
func IncrementDbWriteDropped() {
	amfStats.dbWriteDropped.Inc()
}
