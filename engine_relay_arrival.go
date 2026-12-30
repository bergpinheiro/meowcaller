package meowcaller

import "time"

// relayArrivalGrace is how long an answered 1:1 call waits for a relay it can use.
var relayArrivalGrace = 15 * time.Second

// guardRelayArrival ends an answered 1:1 call whose media has not started after
// relayArrivalGrace. It starts with the first usable relay, so none has arrived: nothing
// else ends such a call, and both sides would sit on "Connecting".
func (e *engine) guardRelayArrival(callID string, m *engineCall) {
	grace := relayArrivalGrace
	time.AfterFunc(grace, func() {
		e.mu.Lock()
		waiting := e.calls[callID] == m && !m.group && !m.started
		e.mu.Unlock()
		if !waiting {
			return
		}
		e.c.log.Warn().Str("call_id", callID).Dur("grace", grace).Msg("no usable relay arrived for the answered call")
		e.terminateAfterMediaLoss(callID, m)
	})
}
