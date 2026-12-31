package meowcaller

import (
	"bytes"
	"context"
	"crypto/rand"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/pion/datachannel"
	"github.com/pion/dtls/v3"
	"github.com/pion/dtls/v3/pkg/crypto/selfsign"
	"github.com/pion/logging"
	"github.com/pion/sctp"
	"github.com/purpshell/meowcaller/relay"
	"github.com/purpshell/meowcaller/rtp"
	"github.com/rs/zerolog"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

var (
	loopbackSelf = types.JID{User: "100000000000001", Device: 1, Server: types.HiddenUserServer}
	loopbackPeer = types.JID{User: "200000000000002", Server: types.HiddenUserServer}
)

// loopback is a live 1:1 call between two engines of this process: real media loops, SRTP and
// DTLS/SCTP, with a local socket in place of the WhatsApp relay and a function call in place of
// its signaling.
type loopback struct {
	call, contact *Call
	key           []byte

	mu     sync.Mutex
	chans  []*datachannel.DataChannel
	ours   []relayedPacket // what our side sent to the relay
	states []string        // <video> states our side sent
}

type relayedPacket struct {
	kind relay.RelayPacketKind
	data []byte
}

func newLoopback(t *testing.T, video bool) *loopback {
	t.Helper()
	l := &loopback{key: make([]byte, 32)}
	_, _ = rand.Read(l.key)
	cert, err := selfsign.GenerateSelfSignedWithDNS("loopback")
	if err != nil {
		t.Fatalf("relay certificate: %v", err)
	}
	ln, err := dtls.ListenWithOptions("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)}, dtls.WithCertificates(cert))
	if err != nil {
		t.Fatalf("relay listener: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}
			go l.serve(conn)
		}
	}()

	endpoint := relayEndpoint{relayName: "loopback", addresses: []relayAddress{{
		ipv4: "127.0.0.1", port: uint16(ln.Addr().(*net.UDPAddr).Port),
	}}}
	side := func(self, remote types.JID, phase CallPhase, direction CallDirection) *Call {
		c := &Client{log: zerolog.Nop()}
		c.eng = newEngine(c)
		call := &Call{eng: c.eng, id: "CID", peer: remote, phase: phase}
		c.eng.calls["CID"] = &engineCall{
			call: call, callKey: bytes.Clone(l.key), selfLID: self.String(), peerLID: remote.String(),
			creator: loopbackPeer, from: remote, direction: direction,
			localVideo: video, remoteVideo: video,
			relay: &relayData{
				relayKeyASCII: []byte("bG9vcGJhY2s="), relayTokens: [][]byte{[]byte("token")},
				endpoints: []relayEndpoint{endpoint},
			},
		}
		return call
	}
	l.call = side(loopbackSelf, loopbackPeer, CallPhaseRinging, CallDirectionIncoming)
	l.contact = side(loopbackPeer, loopbackSelf, CallPhaseCalling, CallDirectionOutgoing)
	l.call.eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		child := node.GetChildren()[0]
		if child.Tag == "video" {
			l.mu.Lock()
			l.states = append(l.states, child.AttrGetter().String("state"))
			l.mu.Unlock()
			go l.contact.eng.onVideoStanza(&child)
		}
		return nil
	}
	l.contact.eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		if child := node.GetChildren()[0]; child.Tag == "video" {
			go l.call.eng.onVideoStanza(&child)
		}
		return nil
	}
	t.Cleanup(func() {
		l.call.eng.finishCall("CID", "test over")
		l.contact.eng.finishCall("CID", "test over")
	})
	return l
}

// connect answers the call and waits until our side hears the contact.
func (l *loopback) connect(t *testing.T) {
	t.Helper()
	l.contact.eng.maybeStartMedia("CID")
	if err := l.call.Answer(); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	waitUntil(t, "the call to become active", func() bool { return l.call.State() == CallPhaseActive })
}

// serve relays media between the two sides and keeps a copy of what ours sent.
func (l *loopback) serve(conn net.Conn) {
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
	l.mu.Lock()
	l.chans = append(l.chans, dc)
	l.mu.Unlock()
	ourSSRCs := l.ssrcs(loopbackSelf)
	buf := make([]byte, 2048)
	for {
		n, err := dc.Read(buf)
		if err != nil {
			return
		}
		packet := relayedPacket{kind: relay.ClassifyRelayPacket(buf[:n]), data: bytes.Clone(buf[:n])}
		if packet.kind != relay.RelayPacketRtp && packet.kind != relay.RelayPacketRtcp {
			continue
		}
		l.mu.Lock()
		if _, ours := ourSSRCs[packet.ssrc()]; ours {
			l.ours = append(l.ours, packet)
		}
		chans := append([]*datachannel.DataChannel(nil), l.chans...)
		l.mu.Unlock()
		for _, other := range chans {
			if other != dc {
				_, _ = other.Write(packet.data)
			}
		}
	}
}

func (p relayedPacket) ssrc() uint32 {
	if p.kind == relay.RelayPacketRtcp {
		ssrc, _ := rtp.ParseRtcpSenderSsrc(p.data)
		return ssrc
	}
	header, _ := rtp.ParseRtpHeader(p.data)
	return header.Ssrc
}

// ssrcs maps a side's audio, video and app-data streams to their slot.
func (l *loopback) ssrcs(side types.JID) map[uint32]uint32 {
	out := map[uint32]uint32{}
	for _, slot := range []uint32{0, rtp.VideoSlotWord, rtp.AppDataSlotWord} {
		ssrc, _ := rtp.DeriveWasmParticipantSsrc("CID", rtp.FormatE2ESrtpParticipantID(side.String()), slot)
		out[ssrc] = slot
	}
	return out
}

func (l *loopback) videoSSRC(side types.JID) uint32 {
	ssrc, _ := rtp.DeriveWasmParticipantSsrc("CID", rtp.FormatE2ESrtpParticipantID(side.String()), rtp.VideoSlotWord)
	return ssrc
}

// takeOurs returns and clears what our side sent since the last call.
func (l *loopback) takeOurs() []relayedPacket {
	l.mu.Lock()
	defer l.mu.Unlock()
	taken := l.ours
	l.ours = nil
	return taken
}

// playVideo makes the contact send a frame every 50 ms; the first one and every one it is asked
// for are keyframes.
func (l *loopback) playVideo(t *testing.T) (keyframesAsked func() int) {
	t.Helper()
	var mu sync.Mutex
	asked, idrDue := 0, true
	l.contact.OnVideoKeyframeRequest(func() {
		mu.Lock()
		defer mu.Unlock()
		asked++
		idrDue = true
	})
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	go func() {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
			}
			mu.Lock()
			idr := idrDue
			idrDue = false
			mu.Unlock()
			_ = l.contact.SendVideoWithDuration(testAccessUnit(idr, 3000), 50*time.Millisecond)
		}
	}()
	return func() int {
		mu.Lock()
		defer mu.Unlock()
		return asked
	}
}

// sendRotated makes the contact send one single-packet frame with a rotation value and returns
// its RTP timestamp.
func (l *loopback) sendRotated(t *testing.T, rotation uint8, nalu []byte) uint32 {
	t.Helper()
	l.contact.eng.mu.Lock()
	sender := l.contact.eng.calls["CID"].videoTx
	l.contact.eng.mu.Unlock()
	sender.mu.Lock()
	defer sender.mu.Unlock()
	sender.stream.SetTimestampStride(4500)
	header := sender.stream.NextPacket(true, rtp.VideoMediaFrameInfoDelta|rotation)
	packet, err := sender.pipe.ProtectRTP(&header, nalu)
	if err != nil {
		t.Fatalf("protect video: %v", err)
	}
	if _, err = sender.ch.Send(packet); err != nil {
		t.Fatalf("send video: %v", err)
	}
	return header.Timestamp
}

// skipVideoPacket loses one packet of the contact's video.
func (l *loopback) skipVideoPacket() {
	l.contact.eng.mu.Lock()
	sender := l.contact.eng.calls["CID"].videoTx
	l.contact.eng.mu.Unlock()
	sender.mu.Lock()
	sender.stream.NextPacket(true, rtp.VideoMediaFrameInfoDelta)
	sender.mu.Unlock()
}

func testAccessUnit(idr bool, size int) []byte {
	kind := byte(0x41)
	if idr {
		kind = 0x65
	}
	return append([]byte{0, 0, 0, 1, kind}, bytes.Repeat([]byte{0xab}, size)...)
}

func waitUntil(t *testing.T, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
