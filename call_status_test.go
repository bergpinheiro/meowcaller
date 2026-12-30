package meowcaller

import (
	"context"
	"testing"

	waBinary "go.mau.fi/whatsmeow/binary"
)

// The call's address moves when it becomes a group call; under -race this fails if Reject
// or Hangup reads it outside the lock.
func TestEndingACallReadsItsAddressUnderTheLock(t *testing.T) {
	for name, end := range map[string]func(*Call) error{"reject": (*Call).Reject, "hangup": (*Call).Hangup} {
		eng, call := testEngineWithRingingIncomingCall()
		eng.sendCallNode = func(context.Context, waBinary.Node) error { return nil }
		m := eng.calls["CID"]
		moved := make(chan struct{})
		go func() {
			defer close(moved)
			for range 1000 {
				eng.mu.Lock()
				m.from = creatorJID()
				eng.mu.Unlock()
			}
		}()
		if err := end(call); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		<-moved
	}
}
