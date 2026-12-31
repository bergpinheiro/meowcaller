package meowcaller

import (
	"errors"
	"sync"
	"time"
)

// videoKeyframeResend is how long a request waits for its keyframe before it goes out again:
// the relay channel does not retransmit, and a phone sends few keyframes on its own.
const videoKeyframeResend = time.Second

// keyframeRequests asks the peer for keyframes, after packet loss and for a consumer that
// cannot start without one. While someone watches, a request repeats until the keyframe arrives.
type keyframeRequests struct {
	send func(ssrc uint32) error

	mu      sync.Mutex
	waiting map[uint32]bool // one entry per video stream seen
	last    map[uint32]time.Time
	early   bool // asked for before any video arrived
}

func newKeyframeRequests(send func(ssrc uint32) error) *keyframeRequests {
	return &keyframeRequests{send: send, waiting: map[uint32]bool{}, last: map[uint32]time.Time{}}
}

// request asks every stream for a keyframe, or the first one to appear when there is none yet.
func (k *keyframeRequests) request(now time.Time) error {
	k.mu.Lock()
	var due []uint32
	for ssrc := range k.waiting {
		k.waiting[ssrc] = true
		if shouldSendVideoPLI(k.last, ssrc, now) {
			due = append(due, ssrc)
		}
	}
	k.early = len(k.waiting) == 0
	k.mu.Unlock()
	var errs []error
	for _, ssrc := range due {
		errs = append(errs, k.send(ssrc))
	}
	return errors.Join(errs...)
}

// packet records one packet of a stream, asking for a keyframe when loss broke the stream or,
// while someone watches, when an earlier request is still unanswered.
func (k *keyframeRequests) packet(ssrc uint32, lost, watched bool, now time.Time) error {
	k.mu.Lock()
	waiting, seen := k.waiting[ssrc]
	if !seen && k.early {
		// The stream usually opens with a keyframe, so give it a moment.
		waiting, k.early = true, false
		k.last[ssrc] = now.Add(videoPLIInterval - videoKeyframeResend)
	}
	waiting = watched && (waiting || lost)
	k.waiting[ssrc] = waiting
	due := lost && shouldSendVideoPLI(k.last, ssrc, now)
	if !due && waiting && now.Sub(k.last[ssrc]) >= videoKeyframeResend {
		k.last[ssrc] = now
		due = true
	}
	k.mu.Unlock()
	if !due {
		return nil
	}
	return k.send(ssrc)
}

// arrived records a keyframe of a stream.
func (k *keyframeRequests) arrived(ssrc uint32) {
	k.mu.Lock()
	k.waiting[ssrc] = false
	k.mu.Unlock()
}

// forget drops a stream that left the call.
func (k *keyframeRequests) forget(ssrc uint32) {
	k.mu.Lock()
	delete(k.waiting, ssrc)
	delete(k.last, ssrc)
	k.mu.Unlock()
}

// RequestPeerKeyframe asks the peer for a video keyframe, for a consumer that starts in the
// middle of the stream. Attach the sink with ReceiveVideo first: while there is one, the request
// is repeated until the keyframe arrives, so one call is enough. It can be made before the
// peer's video starts, and fails when the call has no media.
func (c *Call) RequestPeerKeyframe() error {
	e := c.eng
	e.mu.Lock()
	var keyframes *keyframeRequests
	if m := e.calls[c.id]; m != nil {
		keyframes = m.keyframes
	}
	e.mu.Unlock()
	if keyframes == nil {
		return errors.New("meowcaller: call has no active video media")
	}
	return keyframes.request(time.Now())
}
