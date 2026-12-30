package meowcaller

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/purpshell/meowcaller/stun"
)

// relayFanout runs one logical media channel across every usable relay in the
// offer, mirroring the reference implementation's bind-to-all model: outbound
// packets broadcast to every relay, inbound merges from all of them.
//
// Phones run client-side relay election shortly after accept and move their
// media to whichever offered relay they measured closest — which is frequently
// not the first one listed. A callee bound to a single relay goes deaf at that
// moment (observed live as 5–8 comfort-noise packets then permanent silence;
// issues #21 and #22). Being connected everywhere makes the election
// outcome irrelevant. WhatsApp Web callers never migrate, which is why
// single-relay binding appeared to work when tested from web.
type relayFanout struct {
	chans  []relayChannel
	eps    []*relayEndpoint
	allocs [][]byte

	packets   chan []byte
	done      chan struct{}
	closeOnce sync.Once

	mu      sync.Mutex
	closed  bool
	live    int
	pending int    // relays still being dialled
	swaps   uint64 // changes to chans: a relay replaced or joined late
}

// fanoutBacklog bounds merged inbound packets awaiting Recv. At 60ms audio
// cadence even a multi-relay burst sits far below this; overflow drops rather
// than blocks so one slow consumer can't stall the per-relay readers.
const fanoutBacklog = 256

var errFanoutClosed = errors.New("meowcaller: relay fanout closed")

// newRelayFanout takes ownership of the channels and their matching per-relay
// allocate payloads, and starts one reader per channel. pending is how many relays are
// still being dialled: a reader may look at it as soon as it starts.
func newRelayFanout(chans []relayChannel, allocs [][]byte, eps []*relayEndpoint, pending int) *relayFanout {
	// Source of truth: https://github.com/JotaDev66/WaCalls/blob/edeb31f0427aba896639db503153b777a405eccf/internal/voip/transport/sctprelay.go#L105-L127
	f := &relayFanout{
		chans:   chans,
		allocs:  allocs,
		eps:     eps,
		packets: make(chan []byte, fanoutBacklog),
		done:    make(chan struct{}),
		live:    len(chans),
		pending: pending,
	}
	for _, ch := range chans {
		go f.readLoop(ch)
	}
	return f
}

// dialledRelay is the outcome of joining one relay of the offer.
type dialledRelay struct {
	ch       relayChannel
	ep       *relayEndpoint
	allocate []byte
	err      error
}

// connectRelays joins every usable relay in the offer of a 1:1 call at once and returns
// as soon as one answers, with that relay's allocate; the others join the fanout as they
// answer. Phones run client relay election shortly after accept and migrate their media
// to the offered relay they measured closest; being bound everywhere makes that migration
// a non-event. A group call connects to the preferred relay only.
//
// NOT VALIDATED: live-relay only.
func (e *engine) connectRelays(ctx context.Context, callID string, call *Call, rd *relayData, streamSsrcs [9]uint32, inbound bool) (*relayFanout, []byte, error) {
	// Source of truth: https://github.com/purpshell/meowcaller/pull/26
	primary := getMediaRelayEndpoint(rd, inbound)
	if primary == nil || len(primary.addresses) == 0 {
		return nil, nil, fmt.Errorf("relay has no usable endpoint")
	}
	e.mu.Lock()
	m := e.mediaCallLocked(callID, call)
	group := m != nil && m.group
	e.mu.Unlock()
	targets := []*relayEndpoint{primary}
	if !group {
		targets = distinctRelays(primary, rd.endpoints)
	}

	dialled := make(chan dialledRelay, len(targets))
	for _, ep := range targets {
		go func() {
			one := *rd
			one.endpoints = []relayEndpoint{*ep}
			ch, allocate, err := e.connectAndAllocate(ctx, &one, streamSsrcs, inbound)
			dialled <- dialledRelay{ch, ep, allocate, err}
		}()
	}
	for pending := len(targets) - 1; pending >= 0; pending-- {
		first := <-dialled
		if first.err != nil {
			e.logRelayDialFailed(ctx, first)
			continue
		}
		e.c.log.Info().Str("relay_name", first.ep.relayName).Int("offered", len(targets)).Int("pending", pending).Msg("first relay joined")
		f := newRelayFanout([]relayChannel{first.ch}, [][]byte{first.allocate}, []*relayEndpoint{first.ep}, pending)
		go func() {
			for range pending {
				e.joinLateRelay(ctx, callID, call, f, <-dialled, primary)
			}
		}()
		return f, first.allocate, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	return nil, nil, fmt.Errorf("no relay reachable (%d offered)", len(targets))
}

// joinLateRelay adds to a running fanout a relay that answered after the first one. The
// preferred relay takes the primary place, unless the call became a group call: its
// allocation is already on the relay in that place.
func (e *engine) joinLateRelay(ctx context.Context, callID string, call *Call, f *relayFanout, late dialledRelay, preferred *relayEndpoint) {
	if late.err != nil {
		e.logRelayDialFailed(ctx, late)
		f.dialFailed()
		return
	}
	// The relay forwards nothing until it has seen a consent ping, and drops RTP sent before it.
	var ptx [12]byte
	_, _ = rand.Read(ptx[:])
	ping := stun.BuildWhatsappPing(ptx, e.c.log)
	_, _ = late.ch.Send(ping[:])

	e.mu.Lock()
	m := e.mediaCallLocked(callID, call)
	joined := f.join(late, late.ep == preferred && m != nil && !m.group)
	e.mu.Unlock()
	if !joined {
		_ = late.ch.Close()
		return
	}
	e.c.log.Info().Str("relay_name", late.ep.relayName).Msg("relay joined")
}

// logRelayDialFailed reports a relay that did not answer: survivable while another one does.
func (e *engine) logRelayDialFailed(ctx context.Context, relay dialledRelay) {
	if ctx.Err() == nil {
		e.c.log.Warn().Err(relay.err).Str("relay_name", relay.ep.relayName).Msg("relay connect failed; continuing without it")
	}
}

// distinctRelays lists the usable endpoints by first address, primary first.
func distinctRelays(primary *relayEndpoint, endpoints []relayEndpoint) []*relayEndpoint {
	key := func(ep *relayEndpoint) string {
		return fmt.Sprintf("%s:%d", ep.addresses[0].ipv4, ep.addresses[0].port)
	}
	targets := []*relayEndpoint{primary}
	seen := map[string]bool{key(primary): true}
	for i := range endpoints {
		ep := &endpoints[i]
		if len(ep.addresses) == 0 || seen[key(ep)] {
			continue
		}
		seen[key(ep)] = true
		targets = append(targets, ep)
	}
	return targets
}

// offeredProbes keeps the caller's probes for relays in our offer. The caller's probes
// routinely include its own nearest edge, which is absent from the offer and holds no
// tokens for us; echoing that entry back tells the caller both sides reach it, the
// election picks it, and the caller's media moves to a relay we were never connected to.
func (e *engine) offeredProbes(callID string, probes []rlProbe) []rlProbe {
	// Source of truth: https://github.com/purpshell/meowcaller/pull/26
	offered := map[string]bool{}
	e.mu.Lock()
	if m := e.calls[callID]; m != nil && m.relay != nil {
		for i := range m.relay.endpoints {
			if name := m.relay.endpoints[i].relayName; name != "" {
				offered[name] = true
			}
		}
	}
	e.mu.Unlock()
	if len(offered) == 0 {
		return probes
	}
	var kept []rlProbe
	for _, p := range probes {
		if !offered[p.relayName] {
			e.c.log.Debug().Str("call_id", callID).Str("relay_name", p.relayName).Msg("skipping latency response for relay outside the offer")
			continue
		}
		kept = append(kept, p)
	}
	return kept
}

func (f *relayFanout) readLoop(ch relayChannel) {
	buf := make([]byte, 2048)
	for {
		n, err := ch.Recv(buf)
		if err != nil {
			f.readerExited()
			return
		}
		pkt := make([]byte, n)
		copy(pkt, buf[:n])
		select {
		case f.packets <- pkt:
		case <-f.done:
			return
		default:
			// Backlog full. Live media prefers a dropped packet over a stalled
			// reader; audio recovers next frame, video on the next keyframe.
		}
	}
}

// join adds a relay dialled after the first one, in the primary place when first is set.
// It reports false, leaving the channel to the caller, once the fanout has been closed.
func (f *relayFanout) join(late dialledRelay, first bool) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pending--
	if f.closed {
		return false
	}
	at := len(f.chans)
	if first {
		at = 0
	}
	// Copied: a send in progress holds the current slices.
	f.chans = slices.Insert(slices.Clone(f.chans), at, late.ch)
	f.eps = slices.Insert(slices.Clone(f.eps), at, late.ep)
	f.allocs = slices.Insert(slices.Clone(f.allocs), at, late.allocate)
	f.live++
	f.swaps++
	go f.readLoop(late.ch)
	return true
}

// dialFailed takes a relay off the pending count.
func (f *relayFanout) dialFailed() {
	f.mu.Lock()
	f.pending--
	f.mu.Unlock()
	f.closeIfOver()
}

// readerExited takes a dead relay connection off the live count.
func (f *relayFanout) readerExited() {
	f.mu.Lock()
	f.live--
	f.mu.Unlock()
	f.closeIfOver()
}

// closeIfOver closes the fanout once every relay connection has died and none is still
// being dialled, so Recv unblocks with an error instead of waiting on relays all gone.
func (f *relayFanout) closeIfOver() {
	f.mu.Lock()
	over := f.live == 0 && f.pending == 0
	f.mu.Unlock()
	if over {
		f.Close()
	}
}

// Send broadcasts one packet to every relay, succeeding if at least one relay
// accepted it. The peer reads our stream from whichever relay it elected, and
// the others simply discard.
func (f *relayFanout) Send(data []byte) (int, error) {
	// Source of truth: https://github.com/JotaDev66/WaCalls/blob/edeb31f0427aba896639db503153b777a405eccf/internal/voip/transport/sctprelay.go#L345-L355
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return 0, errFanoutClosed
	}
	chans, swaps := f.chans, f.swaps
	f.mu.Unlock()

	n, err := sendToAll(chans, data)
	if err != nil {
		current, changed, joining := f.afterFailure(swaps)
		if changed {
			return sendToAll(current, data)
		}
		if joining {
			return len(data), nil
		}
	}
	return n, err
}

func sendToAll(chans []relayChannel, data []byte) (int, error) {
	sent := false
	var lastErr error
	for _, ch := range chans {
		if _, err := ch.Send(data); err != nil {
			lastErr = err
			continue
		}
		sent = true
	}
	if !sent {
		if lastErr == nil {
			lastErr = errFanoutClosed
		}
		return 0, lastErr
	}
	return len(data), nil
}

// afterFailure tells a send that failed on every relay what to do, in one look at the
// fanout: try the current relays if they changed after swaps was read, or drop the packet
// if one is still being dialled. Losing the relays already joined ends the call only when
// neither holds.
func (f *relayFanout) afterFailure(swaps uint64) (current []relayChannel, changed, joining bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil, false, false
	}
	return f.chans, f.swaps != swaps, f.pending > 0
}

// Recv pops the next packet from any relay into buf, blocking like the
// single-channel Recv it replaces.
func (f *relayFanout) Recv(buf []byte) (int, error) {
	select {
	case pkt := <-f.packets:
		n := copy(buf, pkt)
		return n, nil
	case <-f.done:
		// Drain anything already merged before reporting closure.
		select {
		case pkt := <-f.packets:
			n := copy(buf, pkt)
			return n, nil
		default:
			return 0, errFanoutClosed
		}
	}
}

// ResendAllocates re-sends each relay its own allocate payload. Allocates embed
// the relay-specific token and XOR-encoded endpoint, so they must never be
// broadcast: relay A's allocate is meaningless to relay B.
func (f *relayFanout) ResendAllocates() error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return errFanoutClosed
	}
	chans, allocs, swaps := f.chans, f.allocs, f.swaps
	f.mu.Unlock()

	sent := false
	var lastErr error
	for i, ch := range chans {
		if i >= len(allocs) || allocs[i] == nil {
			continue
		}
		if _, err := ch.Send(allocs[i]); err != nil {
			lastErr = err
			continue
		}
		sent = true
	}
	if sent || lastErr == nil {
		return nil
	}
	// A relay that joined meanwhile got its allocate when it was dialled.
	if _, changed, joining := f.afterFailure(swaps); changed || joining {
		return nil
	}
	return lastErr
}

// PrimarySend writes to the first relay only. The experimental group-call path
// keeps its original single-relay semantics; only 1:1 calls fan out.
func (f *relayFanout) PrimarySend(data []byte) (int, error) {
	f.mu.Lock()
	if f.closed || len(f.chans) == 0 {
		f.mu.Unlock()
		return 0, errFanoutClosed
	}
	primary, swaps := f.chans[0], f.swaps
	f.mu.Unlock()
	n, err := primary.Send(data)
	if err != nil {
		if current, changed, _ := f.afterFailure(swaps); changed {
			return current[0].Send(data)
		}
	}
	return n, err
}

func (f *relayFanout) Close() error {
	f.closeOnce.Do(func() {
		f.mu.Lock()
		f.closed = true
		chans := f.chans
		f.mu.Unlock()
		close(f.done)
		for _, ch := range chans {
			_ = ch.Close()
		}
	})
	return nil
}

// rtpReplayFilter drops RTP packets already seen on (ssrc, seq). With every
// relay bridging the same session, one packet can arrive once per relay;
// duplicates reaching the playout buffer read as a zero-timestamp delta, which
// resets it and audibly glitches the stream. A 1024-slot ring per SSRC covers
// ~61s of 60ms audio frames — far beyond any realistic reorder window.
type rtpReplayFilter struct {
	streams map[uint32]*replayRing
}

type replayRing struct {
	seen   [1024 / 64]uint64
	seq    [1024]uint16
	primed bool
}

func newRtpReplayFilter() *rtpReplayFilter {
	return &rtpReplayFilter{streams: make(map[uint32]*replayRing)}
}

// Duplicate records (ssrc, seq) and reports whether it was already seen.
func (r *rtpReplayFilter) Duplicate(ssrc uint32, seq uint16) bool {
	ring, ok := r.streams[ssrc]
	if !ok {
		ring = &replayRing{}
		r.streams[ssrc] = ring
	}
	slot := int(seq) % 1024
	word, bit := slot/64, uint(slot%64)
	if ring.primed && ring.seen[word]&(1<<bit) != 0 && ring.seq[slot] == seq {
		return true
	}
	ring.primed = true
	ring.seen[word] |= 1 << bit
	ring.seq[slot] = seq
	return false
}

// BufferedAmount is the largest send backlog among the relay channels.
func (f *relayFanout) BufferedAmount() uint64 {
	f.mu.Lock()
	chans := f.chans
	f.mu.Unlock()
	var most uint64
	for _, ch := range chans {
		if n := ch.BufferedAmount(); n > most {
			most = n
		}
	}
	return most
}

// Endpoint is the relay endpoint the primary channel is connected to.
func (f *relayFanout) Endpoint() *relayEndpoint {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.eps) == 0 {
		return nil
	}
	return f.eps[0]
}

// swap replaces the primary channel with one connected to endpoint and closes the
// one it retires. It fails, leaving the replacement to the caller, once the fanout
// has been closed.
func (f *relayFanout) swap(ch relayChannel, endpoint *relayEndpoint) error {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/5d8f97fe2d73f96d2e042769b432be56b6dc747b/src/voip/transport/native.rs#L850-L864
	f.mu.Lock()
	if f.closed || len(f.chans) == 0 {
		f.mu.Unlock()
		return errFanoutClosed
	}
	retired := f.chans[0]
	chans := append([]relayChannel(nil), f.chans...)
	chans[0] = ch
	f.chans = chans
	eps := append([]*relayEndpoint(nil), f.eps...)
	if len(eps) == 0 {
		eps = []*relayEndpoint{endpoint}
	} else {
		eps[0] = endpoint
	}
	f.eps = eps
	allocs := append([][]byte(nil), f.allocs...)
	if len(allocs) > 0 {
		allocs[0] = nil
	}
	f.allocs = allocs
	// Counted before the retired reader exits, so its exit is not the last relay dying.
	f.live++
	f.swaps++
	f.mu.Unlock()
	go f.readLoop(ch)
	_ = retired.Close()
	return nil
}

// refreshAllocation re-sends the relay allocation on a keepalive tick: the group
// allocation, on the primary relay, once one was sent there, or each relay's own allocate.
// A call that became a group call keeps the latter until its group allocation goes out.
func (f *relayFanout) refreshAllocation(state *groupRelayAllocateState) error {
	if !state.hasGroupAllocation() {
		return f.ResendAllocates()
	}
	return state.SendCurrent(func(packet []byte) error {
		_, err := f.PrimarySend(packet)
		return err
	})
}

// hasGroupAllocation reports whether a group allocation took the place of the first one.
func (s *groupRelayAllocateState) hasGroupAllocation() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.hasGroup
}
