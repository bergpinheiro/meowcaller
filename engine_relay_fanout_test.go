package meowcaller

import (
	"sync"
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
		[]*relayEndpoint{oldEndpoint, otherEndpoint},
		0,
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
	f := newRelayFanout([]relayChannel{newFakeRelayChannel()}, [][]byte{nil}, []*relayEndpoint{{relayName: "old"}}, 0)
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
		f := newRelayFanout([]relayChannel{old}, [][]byte{nil}, []*relayEndpoint{{relayName: "old"}}, 0)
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

// sendCountingRelayChannel counts every Send, including one made after it was closed.
type sendCountingRelayChannel struct {
	*fakeRelayChannel
	attempts atomic.Int32
}

func (c *sendCountingRelayChannel) Send(packet []byte) (int, error) {
	c.attempts.Add(1)
	return c.fakeRelayChannel.Send(packet)
}

func TestRelayFanoutSendAfterCloseIsNotRetried(t *testing.T) {
	for _, primaryOnly := range []bool{false, true} {
		old := newGatedRelayChannel()
		replacement := &sendCountingRelayChannel{fakeRelayChannel: newFakeRelayChannel()}
		f := newRelayFanout([]relayChannel{old}, [][]byte{nil}, []*relayEndpoint{{relayName: "old"}}, 0)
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

func TestRefreshRelayAllocationFollowsTheCurrentCallMode(t *testing.T) {
	for _, group := range []bool{false, true} {
		primary, secondary := newFakeRelayChannel(), newFakeRelayChannel()
		f := newRelayFanout(
			[]relayChannel{primary, secondary},
			[][]byte{[]byte("alloc-primary"), []byte("alloc-secondary")},
			[]*relayEndpoint{{relayName: "primary"}, {relayName: "secondary"}},
			0,
		)
		state := newGroupRelayAllocateStateWithHBHFEC([]byte("alloc-group"), []byte("key"), [2]uint32{1, 2})
		state.hasGroup = group

		if err := f.refreshAllocation(state); err != nil {
			t.Fatalf("group=%v: %v", group, err)
		}
		primary.mu.Lock()
		gotPrimary := append([][]byte(nil), primary.sent...)
		primary.mu.Unlock()
		if group {
			if len(gotPrimary) != 1 || string(gotPrimary[0]) != "alloc-group" || secondary.sentCount() != 0 {
				t.Fatalf("group call refreshed primary=%q secondary=%d, want the group allocation on the primary only", gotPrimary, secondary.sentCount())
			}
		} else if len(gotPrimary) != 1 || string(gotPrimary[0]) != "alloc-primary" || secondary.sentCount() != 1 {
			t.Fatalf("1:1 call refreshed primary=%q secondary=%d, want each relay its own allocate", gotPrimary, secondary.sentCount())
		}
		f.Close()
	}
}

func TestRelayFanoutWaitsForARelayStillBeingDialled(t *testing.T) {
	newFanout := func(pending int) (*relayFanout, *fakeRelayChannel) {
		ch := newFakeRelayChannel()
		f := newRelayFanout([]relayChannel{ch}, [][]byte{[]byte("alloc-first")}, []*relayEndpoint{{relayName: "first"}}, pending)
		return f, ch
	}
	closed := func(f *relayFanout) bool {
		select {
		case <-f.done:
			return true
		case <-time.After(100 * time.Millisecond):
			return false
		}
	}

	f, first := newFanout(1)
	defer f.Close()
	first.Close()
	if closed(f) {
		t.Fatal("losing the only relay joined closed the fanout while another was being dialled")
	}
	if _, err := f.Send([]byte("rtp")); err != nil {
		t.Fatalf("Send while a relay is being dialled: %v", err)
	}
	if err := f.ResendAllocates(); err != nil {
		t.Fatalf("ResendAllocates while a relay is being dialled: %v", err)
	}
	late := newFakeRelayChannel()
	if !f.join(dialledRelay{ch: late, ep: &relayEndpoint{relayName: "late"}, allocate: []byte("alloc-late")}, true) {
		t.Fatal("the late relay was refused")
	}
	if got := f.Endpoint().relayName; got != "late" {
		t.Fatalf("primary = %s, want the relay joined in the primary place", got)
	}
	if err := f.ResendAllocates(); err != nil {
		t.Fatalf("ResendAllocates: %v", err)
	}
	if late.sentCount() != 1 || string(late.sent[0]) != "alloc-late" {
		t.Fatalf("late relay got %q, want its own allocate", late.sent)
	}
	late.Close()
	if !closed(f) {
		t.Fatal("the fanout stayed open with every relay gone and none being dialled")
	}
	if _, err := f.Send([]byte("rtp")); err == nil {
		t.Fatal("Send succeeded on a closed fanout")
	}
	if f.join(dialledRelay{ch: newFakeRelayChannel(), ep: &relayEndpoint{}}, false) {
		t.Fatal("a closed fanout took a relay")
	}

	f, first = newFanout(1)
	defer f.Close()
	first.Close()
	waitVoice(t, "the lost relay to be noticed", func() bool { f.mu.Lock(); defer f.mu.Unlock(); return f.live == 0 })
	f.dialFailed()
	if !closed(f) {
		t.Fatal("the fanout stayed open after the last relay being dialled failed")
	}
	f, _ = newFanout(1)
	defer f.Close()
	f.dialFailed()
	if closed(f) {
		t.Fatal("a failed dial closed the fanout although a relay is up")
	}
}

// onceGatedRelayChannel holds only its first Send.
type onceGatedRelayChannel struct {
	*gatedRelayChannel
	once sync.Once
}

func (c *onceGatedRelayChannel) Send(packet []byte) (int, error) {
	c.once.Do(func() { close(c.entered); <-c.gate })
	return c.fakeRelayChannel.Send(packet)
}

func TestRelayFanoutSendFailingWhileARelayJoinsIsNotTheEnd(t *testing.T) {
	for name, send := range map[string]func(*relayFanout) error{
		"packet":    func(f *relayFanout) error { _, err := f.Send([]byte("rtp")); return err },
		"allocates": (*relayFanout).ResendAllocates,
	} {
		dead := &onceGatedRelayChannel{gatedRelayChannel: newGatedRelayChannel()}
		f := newRelayFanout([]relayChannel{dead}, [][]byte{[]byte("alloc")}, []*relayEndpoint{{}}, 1)
		result := make(chan error, 1)
		go func() { result <- send(f) }()
		<-dead.entered
		dead.Close()
		late := newFakeRelayChannel()
		if !f.join(dialledRelay{ch: late, ep: &relayEndpoint{}, allocate: []byte("alloc-late")}, false) {
			t.Fatalf("%s: the late relay was refused", name)
		}
		close(dead.gate)
		if err := <-result; err != nil {
			t.Errorf("%s: %v with the late relay up; the loop sending it stops for good on an error", name, err)
		}
		f.Close()
	}
}

func TestRelayFanoutCountsTheRelaysBeingDialledFromTheStart(t *testing.T) {
	for range 5000 {
		gone := newFakeRelayChannel()
		gone.Close()
		f := newRelayFanout([]relayChannel{gone}, [][]byte{nil}, []*relayEndpoint{{}}, 1)
		if _, err := f.Send([]byte("rtp")); err != nil {
			t.Fatalf("a relay that dropped at once ended the call while another was being dialled: %v", err)
		}
		f.Close()
	}
}
