package meowcaller

import (
	"sync/atomic"
	"testing"
	"time"
)

func TestRelayFanoutSwapMovesThePrimaryToTheReplacement(t *testing.T) {
	oldCh, newCh, otherCh := newFakeRelayChannel(), newFakeRelayChannel(), newFakeRelayChannel()
	oldEndpoint, otherEndpoint := &relayEndpoint{relayName: "old"}, &relayEndpoint{relayName: "other"}
	newEndpoint := &relayEndpoint{relayName: "new"}
	f := newRelayFanout(
		[]relayChannel{oldCh, otherCh},
		[][]byte{[]byte("alloc-old"), []byte("alloc-other")},
		[]string{"old", "other"},
		[]*relayEndpoint{oldEndpoint, otherEndpoint},
	)
	defer f.Close()

	if got := f.Endpoint(); got != oldEndpoint {
		t.Fatalf("Endpoint before swap = %v, want the old relay", got)
	}
	if err := f.swap(newCh, newEndpoint); err != nil {
		t.Fatalf("swap: %v", err)
	}
	select {
	case <-oldCh.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("swap left the retired channel open")
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		f.mu.Lock()
		live, closed := f.live, f.closed
		f.mu.Unlock()
		if closed {
			t.Fatal("the retired reader's exit closed the fanout")
		}
		if live == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("live readers = %d after the swap, want 2", live)
		}
		time.Sleep(time.Millisecond)
	}

	if got := f.Endpoint(); got != newEndpoint {
		t.Fatalf("Endpoint after swap = %v, want the new relay", got)
	}
	if _, err := f.Send([]byte("rtp")); err != nil {
		t.Fatalf("Send after swap: %v", err)
	}
	if oldCh.sentCount() != 0 || newCh.sentCount() != 1 || otherCh.sentCount() != 1 {
		t.Fatalf("sent old/new/other = %d/%d/%d, want 0/1/1", oldCh.sentCount(), newCh.sentCount(), otherCh.sentCount())
	}
	if err := f.ResendAllocates(); err != nil {
		t.Fatalf("ResendAllocates: %v", err)
	}
	if newCh.sentCount() != 1 || otherCh.sentCount() != 2 {
		t.Fatalf("allocates resent to new/other = %d/%d, want 0/1", newCh.sentCount()-1, otherCh.sentCount()-1)
	}

	newCh.recv <- []byte("from-new")
	buf := make([]byte, 16)
	n, err := f.Recv(buf)
	if err != nil || string(buf[:n]) != "from-new" {
		t.Fatalf("Recv after swap = %q, %v; want the new channel's packet", buf[:n], err)
	}
}

func TestRelayFanoutSwapAfterCloseFails(t *testing.T) {
	f := newRelayFanout([]relayChannel{newFakeRelayChannel()}, [][]byte{nil}, []string{"old"}, []*relayEndpoint{{relayName: "old"}})
	f.Close()
	replacement := newFakeRelayChannel()
	if err := f.swap(replacement, &relayEndpoint{relayName: "new"}); err == nil {
		t.Fatal("swap on a closed fanout succeeded")
	}
	select {
	case <-replacement.closed:
		t.Fatal("a failed swap closed the replacement, which the caller still owns")
	default:
	}
}

// gatedRelayChannel holds a Send until the test opens the gate, so a swap can
// retire the channel in the middle of it.
type gatedRelayChannel struct {
	*fakeRelayChannel
	entered chan struct{}
	gate    chan struct{}
}

func newGatedRelayChannel() *gatedRelayChannel {
	return &gatedRelayChannel{fakeRelayChannel: newFakeRelayChannel(), entered: make(chan struct{}), gate: make(chan struct{})}
}

func (c *gatedRelayChannel) Send(packet []byte) (int, error) {
	close(c.entered)
	<-c.gate
	return c.fakeRelayChannel.Send(packet)
}

func TestRelayFanoutSendRacingASwapReachesTheReplacement(t *testing.T) {
	for _, primaryOnly := range []bool{false, true} {
		old, replacement := newGatedRelayChannel(), newFakeRelayChannel()
		f := newRelayFanout([]relayChannel{old}, [][]byte{nil}, []string{"old"}, []*relayEndpoint{{relayName: "old"}})
		result := make(chan error, 1)
		go func() {
			var err error
			if primaryOnly {
				_, err = f.PrimarySend([]byte("rtp"))
			} else {
				_, err = f.Send([]byte("rtp"))
			}
			result <- err
		}()
		<-old.entered
		if err := f.swap(replacement, &relayEndpoint{relayName: "new"}); err != nil {
			t.Fatalf("swap: %v", err)
		}
		close(old.gate)
		if err := <-result; err != nil {
			t.Fatalf("primaryOnly=%v: a send racing the swap failed: %v", primaryOnly, err)
		}
		if replacement.sentCount() != 1 {
			t.Fatalf("primaryOnly=%v: replacement got %d packets, want 1", primaryOnly, replacement.sentCount())
		}
		f.Close()
	}
}

// countingRelayChannel counts every Send, including one made after it was closed.
type countingRelayChannel struct {
	*fakeRelayChannel
	attempts atomic.Int32
}

func (c *countingRelayChannel) Send(packet []byte) (int, error) {
	c.attempts.Add(1)
	return c.fakeRelayChannel.Send(packet)
}

func TestRelayFanoutSendAfterCloseIsNotRetried(t *testing.T) {
	for _, primaryOnly := range []bool{false, true} {
		old := newGatedRelayChannel()
		replacement := &countingRelayChannel{fakeRelayChannel: newFakeRelayChannel()}
		f := newRelayFanout([]relayChannel{old}, [][]byte{nil}, []string{"old"}, []*relayEndpoint{{relayName: "old"}})
		result := make(chan error, 1)
		go func() {
			var err error
			if primaryOnly {
				_, err = f.PrimarySend([]byte("rtp"))
			} else {
				_, err = f.Send([]byte("rtp"))
			}
			result <- err
		}()
		<-old.entered
		if err := f.swap(replacement, &relayEndpoint{relayName: "new"}); err != nil {
			t.Fatalf("swap: %v", err)
		}
		f.Close()
		close(old.gate)
		if err := <-result; err == nil {
			t.Fatalf("primaryOnly=%v: a send interrupted by Close succeeded", primaryOnly)
		}
		if n := replacement.attempts.Load(); n != 0 {
			t.Fatalf("primaryOnly=%v: a send interrupted by Close was retried %d times", primaryOnly, n)
		}
	}
}
