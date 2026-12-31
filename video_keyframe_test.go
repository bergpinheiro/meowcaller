package meowcaller

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/purpshell/meowcaller/rtp"
)

type keyframeProbe struct {
	*keyframeRequests
	asked []uint32
}

func newKeyframeProbe() *keyframeProbe {
	p := &keyframeProbe{}
	p.keyframeRequests = newKeyframeRequests(func(ssrc uint32) error {
		p.asked = append(p.asked, ssrc)
		return nil
	})
	return p
}

func (p *keyframeProbe) wantAsked(t *testing.T, when string, want int) {
	t.Helper()
	if len(p.asked) != want {
		t.Fatalf("%s: asked %d times, want %d", when, len(p.asked), want)
	}
}

func TestKeyframeRequestRepeatsUntilTheKeyframe(t *testing.T) {
	p, start := newKeyframeProbe(), time.Now()
	at := func(d time.Duration) time.Time { return start.Add(d) }

	_ = p.packet(7, false, true, at(0))
	p.wantAsked(t, "an undamaged stream", 0)
	_ = p.request(at(0))
	p.wantAsked(t, "the request", 1)
	_ = p.packet(7, false, true, at(900*time.Millisecond))
	p.wantAsked(t, "before the resend is due", 1)
	_ = p.packet(7, false, true, at(1000*time.Millisecond))
	p.wantAsked(t, "the resend", 2)
	p.arrived(7)
	_ = p.packet(7, false, true, at(5*time.Second))
	p.wantAsked(t, "after the keyframe", 2)
	if p.asked[0] != 7 || p.asked[1] != 7 {
		t.Fatalf("asked streams %v, want 7", p.asked)
	}
}

func TestKeyframeRequestAfterLossRepeatsToo(t *testing.T) {
	p, start := newKeyframeProbe(), time.Now()
	_ = p.packet(7, true, true, start)
	p.wantAsked(t, "the loss", 1)
	_ = p.packet(7, true, true, start.Add(200*time.Millisecond))
	p.wantAsked(t, "a second loss within the interval", 1)
	_ = p.packet(7, true, true, start.Add(300*time.Millisecond))
	p.wantAsked(t, "a loss after the interval", 2)
	_ = p.packet(7, false, true, start.Add(1300*time.Millisecond))
	p.wantAsked(t, "still no keyframe", 3)
}

// Without a consumer a loss is asked about once, as the library always did.
func TestKeyframeRequestDoesNotRepeatUnwatched(t *testing.T) {
	p, start := newKeyframeProbe(), time.Now()
	_ = p.packet(7, true, false, start)
	_ = p.packet(7, false, false, start.Add(2*time.Second))
	p.wantAsked(t, "a loss nobody sees", 1)
	_ = p.request(start.Add(3 * time.Second))
	p.wantAsked(t, "a consumer arrives", 2)
}

func TestKeyframeRequestsAreLimited(t *testing.T) {
	p, start := newKeyframeProbe(), time.Now()
	_ = p.packet(7, false, true, start)
	for i := range 10 {
		_ = p.request(start.Add(time.Duration(i) * 20 * time.Millisecond))
	}
	p.wantAsked(t, "ten requests in 200 ms", 1)
}

func TestKeyframeRequestBeforeTheVideoStarts(t *testing.T) {
	p, start := newKeyframeProbe(), time.Now()
	_ = p.request(start)
	_ = p.packet(7, false, true, start.Add(time.Second))
	p.wantAsked(t, "the stream just opened", 0)
	_ = p.packet(7, false, true, start.Add(1300*time.Millisecond))
	p.wantAsked(t, "it opened without a keyframe", 1)
	_ = p.packet(8, false, true, start.Add(1400*time.Millisecond))
	_ = p.packet(8, false, true, start.Add(9*time.Second))
	p.wantAsked(t, "another stream nobody asked about", 1)

	p = newKeyframeProbe()
	_ = p.request(start)
	_ = p.packet(7, false, true, start)
	p.arrived(7)
	_ = p.packet(7, false, true, start.Add(5*time.Second))
	p.wantAsked(t, "it opened with a keyframe", 0)
}

func TestKeyframeRequestReportsAFailedSend(t *testing.T) {
	down := errors.New("relay down")
	k := newKeyframeRequests(func(uint32) error { return down })
	if err := k.packet(7, false, true, time.Now()); err != nil {
		t.Fatalf("nothing was asked, got %v", err)
	}
	if err := k.request(time.Now()); !errors.Is(err, down) {
		t.Fatalf("request error = %v, want the send error", err)
	}
	if err := k.packet(8, true, true, time.Now()); !errors.Is(err, down) {
		t.Fatalf("loss error = %v, want the send error", err)
	}
}

// The contact never answers, so a watched loss is asked about again and an unwatched one is not.
func TestLostVideoIsAskedAboutAgainWhileWatched(t *testing.T) {
	for name, watched := range map[string]bool{"watched": true, "unwatched": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			l := newLoopback(t, true)
			if watched {
				l.call.ReceiveVideo(VideoSinkFunc(func([]byte) {}))
			}
			var asked atomic.Int64
			l.contact.OnVideoKeyframeRequest(func() { asked.Add(1) })
			l.connect(t)
			l.sendRotated(t, 0, []byte{0x65, 0x01})
			l.skipVideoPacket()
			for end := time.Now().Add(2500 * time.Millisecond); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
				l.sendRotated(t, 0, []byte{0x41, 0x02})
			}
			if got := asked.Load(); watched && got < 2 || !watched && got != 1 {
				t.Fatalf("the contact was asked %d times", got)
			}
		})
	}
}

func TestRequestPeerKeyframeReachesTheContact(t *testing.T) {
	t.Parallel()
	l := newLoopback(t, true)
	if err := l.call.RequestPeerKeyframe(); err == nil {
		t.Fatal("RequestPeerKeyframe reported success without media")
	}
	var frames, keyframes atomic.Int64
	l.call.ReceiveVideo(VideoSinkFunc(func(accessUnit []byte) {
		frames.Add(1)
		if rtp.AUHasIDR(accessUnit) {
			keyframes.Add(1)
		}
	}))
	l.connect(t)
	asked := l.playVideo(t)
	waitUntil(t, "video from the contact", func() bool { return frames.Load() > 10 })
	time.Sleep(videoKeyframeResend + 200*time.Millisecond)
	askedBefore, keyframesBefore := asked(), keyframes.Load()

	if err := l.call.RequestPeerKeyframe(); err != nil {
		t.Fatalf("RequestPeerKeyframe: %v", err)
	}
	waitUntil(t, "the keyframe", func() bool { return keyframes.Load() > keyframesBefore })
	time.Sleep(videoKeyframeResend + 200*time.Millisecond)
	if got := asked() - askedBefore; got != 1 {
		t.Fatalf("the contact was asked %d times, want 1", got)
	}
}
