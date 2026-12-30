package meowcaller

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"math"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/datachannel"
	"github.com/pion/dtls/v3"
	"github.com/pion/dtls/v3/pkg/crypto/selfsign"
	"github.com/pion/logging"
	"github.com/pion/sctp"
	"github.com/purpshell/meowcaller/diag"
	"github.com/purpshell/meowcaller/relay"
	"github.com/rs/zerolog"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

// voiceRelay stands in for one WhatsApp relay: it bridges the RTP and RTCP of whoever
// is connected to it, but never that of a side whose media came before its consent ping.
type voiceRelay struct {
	ln     net.Listener
	answer chan struct{} // closed once the relay answers whoever dials it

	mu        sync.Mutex
	conns     []net.Conn
	chans     []*datachannel.DataChannel
	open      int
	allocates [][]byte
	media     int // RTP and RTCP packets bridged
}

func newVoiceRelay(t *testing.T) *voiceRelay {
	t.Helper()
	r := newSilentVoiceRelay(t)
	close(r.answer)
	return r
}

// newSilentVoiceRelay is a relay that leaves every dial unanswered until answer is closed.
func newSilentVoiceRelay(t *testing.T) *voiceRelay {
	t.Helper()
	cert, err := selfsign.GenerateSelfSignedWithDNS("loopback")
	if err != nil {
		t.Fatalf("relay certificate: %v", err)
	}
	ln, err := dtls.ListenWithOptions("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}, dtls.WithCertificates(cert))
	if err != nil {
		t.Fatalf("relay listener: %v", err)
	}
	r := &voiceRelay{ln: ln, answer: make(chan struct{})}
	t.Cleanup(r.stop)
	go func() {
		for {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			go func() {
				select {
				case <-r.answer:
					r.serve(conn)
				case <-t.Context().Done():
					_ = conn.Close()
				}
			}()
		}
	}()
	return r
}

func (r *voiceRelay) serve(conn net.Conn) {
	defer conn.Close()
	assoc, err := sctp.ServerWithOptions(sctp.WithNetConn(conn), sctp.WithName("loopback"))
	if err != nil {
		return
	}
	defer assoc.Close()
	stream, err := assoc.OpenStream(0, sctp.PayloadTypeWebRTCBinary)
	if err != nil {
		return
	}
	stream.SetReliabilityParams(true, sctp.ReliabilityTypeRexmit, 0)
	dc, err := datachannel.Client(stream, &datachannel.Config{
		ChannelType: datachannel.ChannelTypePartialReliableRexmitUnordered, Negotiated: true,
		Label: relay.DataChannelLabel, LoggerFactory: logging.NewDefaultLoggerFactory(),
	})
	if err != nil {
		return
	}
	r.mu.Lock()
	r.conns = append(r.conns, conn)
	r.chans = append(r.chans, dc)
	r.open++
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.open--
		r.mu.Unlock()
	}()
	buf := make([]byte, 2048)
	var pinged, refused bool
	for {
		n, err := dc.Read(buf)
		if err != nil {
			return
		}
		if n > 1 && buf[0] == 0x08 && buf[1] == 0x01 {
			pinged = true
		}
		if n > 60 && relay.ClassifyRelayPacket(buf[:n]) == relay.RelayPacketStun {
			r.mu.Lock()
			r.allocates = append(r.allocates, bytes.Clone(buf[:n]))
			r.mu.Unlock()
		}
		if kind := relay.ClassifyRelayPacket(buf[:n]); kind != relay.RelayPacketRtp && kind != relay.RelayPacketRtcp {
			continue
		}
		if refused = refused || !pinged; refused {
			continue
		}
		r.mu.Lock()
		r.media++
		chans := append([]*datachannel.DataChannel(nil), r.chans...)
		r.mu.Unlock()
		for _, other := range chans {
			if other != dc {
				_, _ = other.Write(bytes.Clone(buf[:n]))
			}
		}
	}
}

// connected returns how many sides joined this relay and are still on it.
func (r *voiceRelay) connected() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.open
}

// joined returns how many connections this relay ever took, and bridged its media packets.
func (r *voiceRelay) joined() (connections, bridged int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.chans), r.media
}

func (r *voiceRelay) stop() {
	_ = r.ln.Close()
	r.mu.Lock()
	conns := r.conns
	r.conns = nil
	r.mu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

func relayDataFor(relays ...*voiceRelay) *relayData {
	rd := &relayData{relayKeyASCII: []byte("bG9vcGJhY2s="), relayTokens: [][]byte{[]byte("token")}}
	for i, r := range relays {
		rd.endpoints = append(rd.endpoints, relayEndpoint{relayName: fmt.Sprintf("relay%d", i), addresses: []relayAddress{{
			ipv4: "127.0.0.1", port: uint16(r.ln.Addr().(*net.UDPAddr).Port),
		}}})
	}
	return rd
}

// voiceSink measures what a side hears.
type voiceSink struct {
	mu      sync.Mutex
	samples int
	loud    int
}

func (s *voiceSink) WriteFrame(frame []float32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.samples += len(frame)
	if rmsFloat32(frame) > 0.01 {
		s.loud += len(frame)
	}
	return nil
}

func (s *voiceSink) Close() error { return nil }

func (s *voiceSink) heard() (samples, loud int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.samples, s.loud
}

type voiceTone struct{ at int }

func (v *voiceTone) ReadFrame() ([]float32, error) {
	frame := make([]float32, FrameSamples)
	for i := range frame {
		frame[i] = 0.3 * float32(math.Sin(2*math.Pi*440*float64(v.at)/SampleRate))
		v.at++
	}
	return frame, nil
}

func (v *voiceTone) Close() error { return nil }

// newVoiceCall is a live 1:1 voice call between two engines of this process, over real media
// loops, SRTP and DTLS/SCTP, with local sockets in place of the WhatsApp relays. Ours is the
// side that answers.
func newVoiceCall(t *testing.T, relays ...*voiceRelay) (ours, contact *Call) {
	t.Helper()
	self := types.JID{User: "100000000000001", Device: 1, Server: types.HiddenUserServer}
	peer := types.JID{User: "200000000000002", Server: types.HiddenUserServer}
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	side := func(me, remote types.JID, phase CallPhase, direction CallDirection) *Call {
		c := &Client{log: zerolog.Nop()}
		c.eng = newEngine(c)
		c.eng.sendCallNode = func(context.Context, waBinary.Node) error { return nil }
		call := &Call{eng: c.eng, id: "CID", peer: remote, phase: phase}
		c.eng.calls["CID"] = &engineCall{
			call: call, callKey: bytes.Clone(key), selfLID: me.String(), peerLID: remote.String(),
			creator: peer, from: remote, direction: direction, relay: relayDataFor(relays...),
		}
		return call
	}
	ours = side(self, peer, CallPhaseRinging, CallDirectionIncoming)
	contact = side(peer, self, CallPhaseCalling, CallDirectionOutgoing)
	t.Cleanup(func() {
		ours.eng.finishCall("CID", "test over")
		contact.eng.finishCall("CID", "test over")
	})
	return ours, contact
}

func waitVoice(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// lateDropped counts the audio packets the media loop recorded as late or repeated.
func lateDropped(t *testing.T, dir string) (dropped int) {
	t.Helper()
	f, err := os.Open(filepath.Join(dir, "rtp.jsonl"))
	if err != nil {
		t.Fatalf("diagnostics: %v", err)
	}
	defer f.Close()
	lines := bufio.NewScanner(f)
	for lines.Scan() {
		if strings.Contains(lines.Text(), "late_dropped") {
			dropped++
		}
	}
	return dropped
}

func TestVoiceCallRunsOverEveryOfferedRelay(t *testing.T) {
	first, second := newVoiceRelay(t), newVoiceRelay(t)
	ours, contact := newVoiceCall(t, first, second)
	dir := t.TempDir()
	rec, err := diag.NewRecorder(dir)
	if err != nil {
		t.Fatal(err)
	}
	ours.eng.c.diag = rec
	oursHears, contactHears := &voiceSink{}, &voiceSink{}
	ours.Receive(oursHears)
	contact.Receive(contactHears)
	ours.Play(&voiceTone{})
	contact.Play(&voiceTone{})

	contact.eng.maybeStartMedia("CID")
	if err := ours.Answer(); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	waitVoice(t, "both sides to become active", func() bool {
		return ours.State() == CallPhaseActive && contact.State() == CallPhaseActive
	})
	waitVoice(t, "both sides to be on both relays", func() bool {
		return first.connected() == 2 && second.connected() == 2
	})
	if ours.lastInboundAudio.Load() == 0 {
		t.Fatal("the peer's audio was decoded but not timed; the error-ack guard would end the call")
	}

	before, loudBefore := oursHears.heard()
	start := time.Now()
	waitVoice(t, "two seconds of voice", func() bool { _, loud := oursHears.heard(); return loud-loudBefore > 2*SampleRate })
	after, _ := oursHears.heard()
	if most := int(time.Since(start).Seconds()*SampleRate) * 13 / 10; after-before > most {
		t.Fatalf("heard %d samples in the time of %d: the voice is repeated", after-before, most*10/13)
	}
	for i, r := range []*voiceRelay{first, second} {
		if _, bridged := r.joined(); bridged == 0 {
			t.Fatalf("relay %d carried no media", i)
		}
	}

	first.stop()
	time.Sleep(500 * time.Millisecond)
	_, loudBefore = oursHears.heard()
	_, contactBefore := contactHears.heard()
	waitVoice(t, "the voice to go on after the first relay died", func() bool {
		_, o := oursHears.heard()
		_, c := contactHears.heard()
		return o-loudBefore > SampleRate && c-contactBefore > SampleRate
	})

	// With the contact gone nothing arrives any more: only the end of the call can release a
	// receive blocked on the relay.
	if err := contact.Hangup(); err != nil {
		t.Fatalf("contact Hangup: %v", err)
	}
	waitVoice(t, "the contact to leave the relay", func() bool { return second.connected() == 1 })
	if err := ours.Hangup(); err != nil {
		t.Fatalf("Hangup: %v", err)
	}
	waitVoice(t, "our side to leave the relay", func() bool { return second.connected() == 0 })
	_ = rec.Close()
	if dropped := lateDropped(t, dir); dropped != 0 {
		t.Fatalf("%d repeated packets reached the audio path, want the fanout to drop them", dropped)
	}
}

// startVoice brings up both sides of a voice call, each playing a tone the other hears.
func startVoice(t *testing.T, ours, contact *Call) (oursHears, contactHears *voiceSink) {
	t.Helper()
	oursHears, contactHears = &voiceSink{}, &voiceSink{}
	ours.Receive(oursHears)
	contact.Receive(contactHears)
	ours.Play(&voiceTone{})
	contact.Play(&voiceTone{})
	contact.eng.maybeStartMedia("CID")
	if err := ours.Answer(); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	return oursHears, contactHears
}

func waitMoreVoice(t *testing.T, what string, sinks ...*voiceSink) {
	t.Helper()
	for _, sink := range sinks {
		_, before := sink.heard()
		waitVoice(t, what, func() bool { _, loud := sink.heard(); return loud-before > SampleRate/2 })
	}
}

func TestVoiceStartsOnTheFirstRelayToAnswerAndTheRestJoinLater(t *testing.T) {
	preferred, fast := newSilentVoiceRelay(t), newVoiceRelay(t)
	ours, contact := newVoiceCall(t, preferred, fast)
	start := time.Now()
	oursHears, contactHears := startVoice(t, ours, contact)
	waitMoreVoice(t, "voice over the relay that answered", oursHears, contactHears)
	if took := time.Since(start); took > 6*time.Second {
		t.Fatalf("voice took %s: it waited for the relay that does not answer", took)
	}
	if n := preferred.connected(); n != 0 {
		t.Fatalf("%d sides on the silent relay, want none yet", n)
	}

	close(preferred.answer)
	waitVoice(t, "both sides to join the late relay", func() bool { return preferred.connected() == 2 })
	fast.stop()
	time.Sleep(500 * time.Millisecond)
	waitMoreVoice(t, "the voice to go on over the late relay alone", oursHears, contactHears)
	if ours.State() != CallPhaseActive || contact.State() != CallPhaseActive {
		t.Fatalf("calls are %v and %v, want both active", ours.State(), contact.State())
	}
}

func TestVoiceSurvivesLosingItsRelayWhileAnotherIsDialled(t *testing.T) {
	fast, slow := newVoiceRelay(t), newSilentVoiceRelay(t)
	ours, contact := newVoiceCall(t, fast, slow)
	oursHears, contactHears := startVoice(t, ours, contact)
	waitMoreVoice(t, "voice over the relay that answered", oursHears, contactHears)

	fast.stop()
	time.Sleep(1500 * time.Millisecond) // past a keepalive tick
	if ours.State() != CallPhaseActive || contact.State() != CallPhaseActive {
		t.Fatalf("calls are %v and %v, want both kept while a relay is being dialled", ours.State(), contact.State())
	}
	close(slow.answer)
	waitMoreVoice(t, "the voice to go on over the relay that answered late", oursHears, contactHears)
}

func TestCallEndsWhenNoOfferedRelayWorks(t *testing.T) {
	ours, _ := newVoiceCall(t, newVoiceRelay(t), newVoiceRelay(t))
	ours.eng.calls["CID"].relay.relayTokens = nil
	ended := make(chan string, 1)
	ours.OnEnd(func(reason string) { ended <- reason })
	if err := ours.Answer(); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	select {
	case reason := <-ended:
		if reason != "media_lost" {
			t.Fatalf("ended with %q, want media_lost", reason)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the call stayed up with no relay")
	}
}

func TestLateRelayTakesThePrimaryPlaceOnlyWhenPreferred(t *testing.T) {
	for name, tc := range map[string]struct {
		preferredLate, becameGroup bool
		primary                    string
	}{
		"preferred late":                {preferredLate: true, primary: "relay0"},
		"other late":                    {primary: "relay0"},
		"preferred late, call is group": {preferredLate: true, becameGroup: true, primary: "relay1"},
	} {
		t.Run(name, func(t *testing.T) {
			fast, late := newVoiceRelay(t), newSilentVoiceRelay(t)
			relays := []*voiceRelay{fast, late}
			if tc.preferredLate {
				relays = []*voiceRelay{late, fast}
			}
			ours, _ := newVoiceCall(t, relays...)
			ch, allocate, err := ours.eng.connectRelays(context.Background(), "CID", ours, relayDataFor(relays...), [9]uint32{1}, true)
			if err != nil {
				t.Fatal(err)
			}
			defer ch.Close()
			if len(ch.chans) != 1 || !bytes.Equal(allocate, ch.allocs[0]) {
				t.Fatalf("started on %d relays, want the one that answered with its allocate", len(ch.chans))
			}
			ours.eng.mu.Lock()
			ours.eng.calls["CID"].group = tc.becameGroup
			ours.eng.mu.Unlock()
			close(late.answer)
			waitVoice(t, "the late relay to join", func() bool {
				ch.mu.Lock()
				defer ch.mu.Unlock()
				return len(ch.chans) == 2 && len(ch.eps) == 2 && len(ch.allocs) == 2
			})
			if got := ch.Endpoint().relayName; got != tc.primary {
				t.Fatalf("primary = %s, want %s", got, tc.primary)
			}
			for i, ep := range ch.eps {
				if onFast := ep.relayName == relayNameOf(fast, relays); bytes.Equal(ch.allocs[i], allocate) != onFast {
					t.Fatalf("the allocate at %d is not the one of %s", i, ep.relayName)
				}
			}
		})
	}
}

func relayNameOf(r *voiceRelay, relays []*voiceRelay) string {
	return fmt.Sprintf("relay%d", slices.Index(relays, r))
}

// trackedSocket is the UDP socket of one relay connection, closed along with it.
type trackedSocket struct {
	net.PacketConn
	open *atomic.Int32
	once sync.Once
}

func (s *trackedSocket) Close() error {
	s.once.Do(func() { s.open.Add(-1) })
	return s.PacketConn.Close()
}

// trackSocketsTo counts the sockets call's engine has open to relay r.
func trackSocketsTo(call *Call, r *voiceRelay) (open *atomic.Int32) {
	open = &atomic.Int32{}
	call.eng.c.mediaPacketConn = func(addr *net.UDPAddr) (net.PacketConn, error) {
		conn, err := net.ListenUDP("udp", nil)
		if err != nil || addr.Port != r.ln.Addr().(*net.UDPAddr).Port {
			return conn, err
		}
		open.Add(1)
		return &trackedSocket{PacketConn: conn, open: open}, nil
	}
	return open
}

func TestRelayAnsweringAfterTheMediaStoppedIsClosed(t *testing.T) {
	fast, late := newVoiceRelay(t), newSilentVoiceRelay(t)
	ours, _ := newVoiceCall(t, fast, late)
	open := trackSocketsTo(ours, late)
	ch, _, err := ours.eng.connectRelays(context.Background(), "CID", ours, relayDataFor(fast, late), [9]uint32{1}, true)
	if err != nil {
		t.Fatal(err)
	}
	_ = ch.Close()
	waitVoice(t, "the silent relay to be dialled", func() bool { return open.Load() == 1 })
	close(late.answer)
	waitVoice(t, "the late connection to be closed", func() bool { return open.Load() == 0 })
}

func TestGroupCallJoinsOnlyThePreferredRelay(t *testing.T) {
	first, second := newVoiceRelay(t), newVoiceRelay(t)
	ours, _ := newVoiceCall(t, first, second)
	ours.eng.calls["CID"].group = true
	ch, allocate, err := ours.eng.connectRelays(context.Background(), "CID", ours, relayDataFor(first, second), [9]uint32{1}, true)
	if err != nil {
		t.Fatal(err)
	}
	defer ch.Close()
	if ch.pending != 0 || len(ch.chans) != 1 || ch.Endpoint().relayName != "relay0" || !bytes.Equal(allocate, ch.allocs[0]) {
		t.Fatalf("joined %d relays starting at %s (%d to come), want relay0 alone", len(ch.chans), ch.Endpoint().relayName, ch.pending)
	}
}

func TestRelayConnectionCompletedAfterTheCallEndedIsClosed(t *testing.T) {
	r := newSilentVoiceRelay(t)
	ours, _ := newVoiceCall(t, r)
	open := trackSocketsTo(ours, r)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ours.eng.dialRelay(ctx, r.ln.Addr().(*net.UDPAddr)); err == nil {
		t.Fatal("dialled a relay for a call that had ended")
	}
	waitVoice(t, "the relay to be dialled", func() bool { return open.Load() == 1 })
	close(r.answer)
	waitVoice(t, "the late connection to be closed", func() bool { return open.Load() == 0 })
}
