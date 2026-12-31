package meowcaller

import (
	"bytes"
	"errors"
	"testing"
	"time"
)

type frameSink struct {
	frames chan VideoFrame
	plain  int
	err    error
}

func (s *frameSink) WriteVideoFrame(frame VideoFrame) error { s.frames <- frame; return s.err }
func (s *frameSink) WriteVideo([]byte) error                { s.plain++; return s.err }
func (s *frameSink) Close() error                           { return nil }

func TestVideoFrameSinkGetsTimeRotationAndKeyframe(t *testing.T) {
	t.Parallel()
	l := newLoopback(t, true)
	sink := &frameSink{frames: make(chan VideoFrame, 8)}
	l.call.ReceiveVideo(sink)
	l.connect(t)

	for _, want := range []struct {
		rotation uint8
		nalu     []byte
		keyframe bool
	}{
		{1, []byte{0x65, 0x11}, true},
		{1, []byte{0x41, 0x22}, false},
		{2, []byte{0x41, 0x33}, false},
		{0, []byte{0x65, 0x44}, true},
	} {
		timestamp := l.sendRotated(t, want.rotation, want.nalu)
		select {
		case got := <-sink.frames:
			if got.Timestamp != timestamp || got.Orientation != int(want.rotation) || got.Keyframe != want.keyframe ||
				!bytes.Equal(got.AccessUnit, append([]byte{0, 0, 0, 1}, want.nalu...)) {
				t.Fatalf("got %+v, want %+v at %d", got, want, timestamp)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("frame %x did not arrive", want.nalu)
		}
	}
	if sink.plain != 0 {
		t.Fatalf("WriteVideo was also called %d times", sink.plain)
	}
}

func TestPlainVideoSinkStillGetsAccessUnits(t *testing.T) {
	var got []byte
	frame := VideoFrame{AccessUnit: []byte{0, 0, 0, 1, 0x65}, Timestamp: 9}
	if err := writeVideoFrame(VideoSinkFunc(func(accessUnit []byte) { got = accessUnit }), frame); err != nil {
		t.Fatalf("write: %v", err)
	}
	if !bytes.Equal(got, frame.AccessUnit) {
		t.Fatalf("got %x", got)
	}
	full := errors.New("disk full")
	if err := writeVideoFrame(&frameSink{frames: make(chan VideoFrame, 1), err: full}, frame); !errors.Is(err, full) {
		t.Fatalf("error = %v, want the sink's", err)
	}
}

type closingVideoSink struct{ closed int }

func (s *closingVideoSink) WriteVideo([]byte) error { return nil }
func (s *closingVideoSink) Close() error            { s.closed++; return errors.New("already logged") }

func TestVideoSinkIsClosedOnceWhenTheCallEnds(t *testing.T) {
	eng, call := testEngineWithOutgoingCall()
	sink := &closingVideoSink{}
	call.ReceiveVideo(sink)
	closedAtEnd := -1
	call.OnEnd(func(string) { closedAtEnd = sink.closed })
	eng.finishCall(call.ID(), "hangup")
	eng.finishCall(call.ID(), "hangup")
	if call.videoSinkRef() != nil {
		t.Fatal("the ended call still holds its video sink")
	}
	if sink.closed != 1 || closedAtEnd != 1 {
		t.Fatalf("closed %d times, %d before OnEnd, want 1 and 1", sink.closed, closedAtEnd)
	}
}
