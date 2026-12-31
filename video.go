package meowcaller

import (
	"bufio"
	"bytes"
	"os"
	"sync"

	"go.mau.fi/whatsmeow/types"
)

// Video in meowcaller is encoded H.264, carried as Annex-B access units (one frame's worth
// of start-code-prefixed NAL units). meowcaller does not encode or decode pixels — an
// external codec (the browser's WebCodecs, a hardware encoder, ffmpeg, …) produces and
// consumes the H.264; meowcaller carries it over the WhatsApp relay. The send/receive model
// mirrors audio (see audio.go): attach a VideoSink with Call.ReceiveVideo for the peer's
// video, and push your encoded frames with Call.SendVideo.

// VideoSink consumes the encoded H.264 access units received from the peer. Attach one with
// Call.ReceiveVideo; the built-in AnnexBRecorder records to a raw .h264 file, or use
// VideoSinkFunc to forward to a callback. Without a sink the peer's video is discarded.
type VideoSink interface {
	// WriteVideo consumes one Annex-B H.264 access unit from the peer.
	WriteVideo(accessUnit []byte) error
	// Close flushes and releases the sink. Safe to call more than once. The call closes its
	// sink when it ends, and a last frame may still arrive after that.
	Close() error
}

// VideoOrientationSink receives display orientation discovered in RTP frame metadata.
// The value is clockwise quarter turns suitable for rendering the decoded frame upright.
type VideoOrientationSink interface {
	SetOrientation(orientation int)
}

// VideoFrame is one H.264 access unit from the peer with what a player or recorder needs to place
// it in time and show it upright.
type VideoFrame struct {
	// AccessUnit is the frame in Annex-B. The receiver may keep it.
	AccessUnit []byte
	// Timestamp is the frame's RTP timestamp, on a 90 kHz clock with an arbitrary start.
	Timestamp uint32
	// Orientation is the raw rotation value of the frame's RTP metadata, or -1 before the first
	// one arrives. An Android phone's frame is upright after Orientation × 90° counterclockwise.
	Orientation int
	// Keyframe reports whether a decoder can start at this frame.
	Keyframe bool
}

// VideoFrameSink is a VideoSink that takes each frame with its metadata: when the sink attached
// with Call.ReceiveVideo implements it, WriteVideoFrame is called instead of WriteVideo.
type VideoFrameSink interface {
	WriteVideoFrame(frame VideoFrame) error
}

func writeVideoFrame(sink VideoSink, frame VideoFrame) error {
	if frames, ok := sink.(VideoFrameSink); ok {
		return frames.WriteVideoFrame(frame)
	}
	return sink.WriteVideo(frame.AccessUnit)
}

// VideoSinkFunc adapts a plain function to a VideoSink (Close is a no-op).
type VideoSinkFunc func(accessUnit []byte)

// WriteVideo calls f.
func (f VideoSinkFunc) WriteVideo(accessUnit []byte) error { f(accessUnit); return nil }

// Close is a no-op for VideoSinkFunc.
func (f VideoSinkFunc) Close() error { return nil }

// VideoState is the peer's video state from a mid-call <video> stanza, delivered to
// Call.OnVideoState.
type VideoState struct {
	// Active reports the peer's camera is on (state == 1).
	Active bool
	// Upgrade reports a mid-call audio→video upgrade (state == 11).
	Upgrade bool
	// Orientation is the peer's device orientation (0..3); rotate the rendered video by
	// Orientation × 90° to display upright.
	Orientation int
	// Raw is the unmapped "state" attribute value.
	Raw int
}

// ParticipantVideoFrame is one authenticated H.264 access unit attributed to a
// participant device. AccessUnit is owned by the callback and may be retained.
type ParticipantVideoFrame struct {
	ParticipantID string
	Sender        types.JID
	Device        types.JID
	PID           uint32
	HasPID        bool
	SSRC          uint32
	Orientation   int
	AccessUnit    []byte
}

func cloneParticipantVideoFrame(frame ParticipantVideoFrame) ParticipantVideoFrame {
	// Source of truth: https://github.com/purpshell/meowcaller/blob/36d54857c74e45ccb08f6444a32d2afa13f20be9/datasheets/group-video-reactions.md#L32-L54
	frame.AccessUnit = bytes.Clone(frame.AccessUnit)
	return frame
}

// annexBRecorder records the peer's H.264 to a raw Annex-B .h264 file.
type annexBRecorder struct {
	mu     sync.Mutex
	f      *os.File
	w      *bufio.Writer
	closed bool
}

// AnnexBRecorder creates a VideoSink that records the peer's H.264 to a raw Annex-B .h264
// file at path (playable directly by ffmpeg/VLC). Close finalizes it — the video analog of
// WAVRecorder.
func AnnexBRecorder(path string) (VideoSink, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &annexBRecorder{f: f, w: bufio.NewWriter(f)}, nil
}

// WriteVideo appends one Annex-B access unit.
func (r *annexBRecorder) WriteVideo(accessUnit []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	_, err := r.w.Write(accessUnit)
	return err
}

// Close flushes and closes the file. Safe to call more than once.
func (r *annexBRecorder) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	if err := r.w.Flush(); err != nil {
		r.f.Close()
		return err
	}
	return r.f.Close()
}
