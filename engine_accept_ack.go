package meowcaller

import "time"

// acceptErrorAckGrace is how long an answered inbound call kept after an error ack
// may go without inbound audio before it is ended. Connected peers send audio (or DTX
// frames, several per second) continuously, so a few seconds is ample.
var acceptErrorAckGrace = 6 * time.Second

// keepAnsweredCall reports whether an error ack leaves callID up because it can only be
// about our <accept>. An account in coexistence with the Cloud API acks our <accept> with
// error 500, yet the caller receives it: the call stays while the peer's audio flows.
func (e *engine) keepAnsweredCall(callID, errCode, ackType string) bool {
	// Source of truth: https://github.com/sanjuniperodee/meowcaller/blob/b3c338029b5b41f27825bb0799dfc955b8d7e850/engine.go#L1050-L1062
	if ackType != "" && ackType != "accept" {
		return false
	}
	m := e.lookup(callID)
	if m == nil || m.group || m.direction != CallDirectionIncoming || !e.acceptGoneOut(m) {
		return false
	}
	e.c.log.Warn().Str("call_id", callID).Str("error_code", errCode).Str("ack_type", ackType).
		Msg("server error ack after our accept; keeping the answered call while audio flows")
	go e.guardAcceptErrorAck(callID, m, errCode, time.Now())
	return true
}

// acceptGoneOut reports whether the inbound call was answered and its <accept> sent, or
// being sent: an error ack can beat the return of the send.
func (e *engine) acceptGoneOut(m *engineCall) bool {
	// Source of truth: https://github.com/sanjuniperodee/meowcaller/blob/b3c338029b5b41f27825bb0799dfc955b8d7e850/engine.go#L700-L704
	e.mu.Lock()
	defer e.mu.Unlock()
	return (m.acceptSent || m.acceptInFlight) && m.call != nil && m.call.State() != CallPhaseRinging
}

// guardAcceptErrorAck ends a call kept after an error ack on its <accept> when no
// inbound audio has arrived since the ack: the accept did not land after all.
func (e *engine) guardAcceptErrorAck(callID string, m *engineCall, errCode string, ackAt time.Time) {
	// Source of truth: https://github.com/sanjuniperodee/meowcaller/blob/b3c338029b5b41f27825bb0799dfc955b8d7e850/engine.go#L708-L720
	time.Sleep(acceptErrorAckGrace)
	if e.lookup(callID) != m {
		return
	}
	if m.call != nil && audioSince(m.call, ackAt) {
		e.c.log.Info().Str("call_id", callID).Str("error_code", errCode).Msg("inbound audio after the error ack; the accept landed")
		return
	}
	e.c.log.Warn().Str("call_id", callID).Str("error_code", errCode).Dur("grace", acceptErrorAckGrace).
		Msg("no inbound audio after the error ack; ending the call")
	e.finishCall(callID, "server:"+errCode)
}

// audioSince reports whether the peer's audio was decoded at or after t.
func audioSince(c *Call, t time.Time) bool {
	// Source of truth: https://github.com/sanjuniperodee/meowcaller/blob/b3c338029b5b41f27825bb0799dfc955b8d7e850/engine.go#L723-L725
	return c.lastInboundAudio.Load() >= t.UnixNano()
}
