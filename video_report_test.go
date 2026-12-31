package meowcaller

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/relay"
	"github.com/purpshell/meowcaller/rtp"
)

// videoTraffic counts what our side sent on its video stream.
type videoTraffic struct {
	rtp, rtcp int
	about     []uint32 // streams the reports describe
}

func (l *loopback) videoTraffic(t *testing.T, packets []relayedPacket) videoTraffic {
	t.Helper()
	receiver, err := newMediaSrtcpReceiver(l.key, loopbackSelf.String())
	if err != nil {
		t.Fatalf("SRTCP receiver: %v", err)
	}
	ssrc := l.videoSSRC(loopbackSelf)
	var out videoTraffic
	for _, packet := range packets {
		if packet.ssrc() != ssrc {
			continue
		}
		if packet.kind == relay.RelayPacketRtp {
			out.rtp++
			continue
		}
		out.rtcp++
		plain, _, ok := receiver.unprotect(ssrc, packet.data)
		if !ok {
			t.Fatal("our video SRTCP does not authenticate")
		}
		if plain[1] == rtp.RtcpPtSr && plain[0]&0x0f == 1 {
			out.about = append(out.about, binary.BigEndian.Uint32(plain[28:32]))
		}
	}
	return out
}

// twoReports is long enough for two periodic SRTCP ticks.
const twoReports = 3200 * time.Millisecond

func TestVoiceCallSendsNothingOnTheVideoStream(t *testing.T) {
	t.Parallel()
	l := newLoopback(t, false)
	l.call.ReceiveVideo(VideoSinkFunc(func([]byte) {}))
	l.connect(t)
	time.Sleep(twoReports)
	sent := l.takeOurs()
	if got := l.videoTraffic(t, sent); got.rtp != 0 || got.rtcp != 0 {
		t.Fatalf("a voice call sent %d video packets and %d video reports", got.rtp, got.rtcp)
	}
	audioReports := 0
	for _, packet := range sent {
		if packet.kind == relay.RelayPacketRtcp {
			audioReports++
		}
	}
	if audioReports < 2 {
		t.Fatalf("a voice call sent %d audio reports, want at least 2", audioReports)
	}
}

func TestVideoReportsFollowTheSink(t *testing.T) {
	t.Parallel()
	l := newLoopback(t, true)
	l.connect(t)
	l.playVideo(t)

	time.Sleep(twoReports)
	if got := l.videoTraffic(t, l.takeOurs()); got.rtp != 0 || got.rtcp != 0 {
		t.Fatalf("nobody watches: sent %d video packets and %d video reports, want none", got.rtp, got.rtcp)
	}

	l.call.ReceiveVideo(VideoSinkFunc(func([]byte) {}))
	time.Sleep(twoReports)
	got := l.videoTraffic(t, l.takeOurs())
	if len(got.about) < 2 || got.rtp != 0 {
		t.Fatalf("watching: %d reports and %d video packets, want at least 2 and none", len(got.about), got.rtp)
	}
	for _, ssrc := range got.about {
		if ssrc != l.videoSSRC(loopbackPeer) {
			t.Fatalf("report describes stream %d, want the peer's video %d", ssrc, l.videoSSRC(loopbackPeer))
		}
	}

	// Group feedback has its own format, untried for a peer we only watch.
	l.call.eng.mu.Lock()
	l.call.eng.calls["CID"].group = true
	l.call.eng.mu.Unlock()
	time.Sleep(1600 * time.Millisecond)
	l.takeOurs()
	time.Sleep(twoReports)
	if got := l.videoTraffic(t, l.takeOurs()); got.rtcp != 0 {
		t.Fatalf("in a group: sent %d video reports, want none", got.rtcp)
	}
}

func TestVideoReportsStopWithTheSink(t *testing.T) {
	t.Parallel()
	l := newLoopback(t, true)
	l.call.ReceiveVideo(VideoSinkFunc(func([]byte) {}))
	l.connect(t)
	l.playVideo(t)
	var reports int
	waitUntil(t, "a video report", func() bool {
		reports += len(l.videoTraffic(t, l.takeOurs()).about)
		return reports > 0
	})
	l.call.ReceiveVideo(nil)
	time.Sleep(200 * time.Millisecond)
	l.takeOurs()
	time.Sleep(twoReports)
	if got := l.videoTraffic(t, l.takeOurs()); got.rtcp != 0 {
		t.Fatalf("stopped watching: sent %d video reports, want none", got.rtcp)
	}
}
