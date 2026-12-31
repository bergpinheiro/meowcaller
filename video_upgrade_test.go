package meowcaller

import (
	"context"
	"errors"
	"testing"

	"github.com/purpshell/meowcaller/signaling"
	waBinary "go.mau.fi/whatsmeow/binary"
)

func voiceCallAskedForVideo() (*engine, *Call, *[]waBinary.Node) {
	eng, call := testEngineWithOutgoingCall()
	m := eng.calls[call.ID()]
	m.localVideo, m.remoteVideo = false, false
	sent := recordCallNodes(eng)
	eng.onVideoStanza(videoStateNode(signaling.VideoStateUpgradeRequestV2))
	return eng, call, sent
}

func TestRejectVideoDeclinesThePendingRequest(t *testing.T) {
	_, call, sent := voiceCallAskedForVideo()
	if err := call.RejectVideo(); err != nil {
		t.Fatalf("RejectVideo: %v", err)
	}
	if len(*sent) != 1 {
		t.Fatalf("sent %d stanzas, want 1", len(*sent))
	}
	want := "call to=" + peerJID().String() + "\n  video call-creator=" + creatorJID().String() +
		" call-id=CID device_orientation=0 state=5\n"
	if got := describeNode((*sent)[0], 0); got != want {
		t.Fatalf("sent:\n%s\nwant:\n%s", got, want)
	}
	if call.IsVideo() || call.State() == CallPhaseEnded {
		t.Fatal("rejecting the request changed the voice call")
	}
	if err := call.RejectVideo(); err == nil {
		t.Fatal("a second RejectVideo found a request to decline")
	}
	if err := call.AcceptVideo(); err == nil {
		t.Fatal("AcceptVideo accepted a declined request")
	}
	if len(*sent) != 1 {
		t.Fatalf("sent %d stanzas after the answer, want 1", len(*sent))
	}
}

func TestRejectVideoCanBeRetriedAfterAFailedSend(t *testing.T) {
	eng, call, _ := voiceCallAskedForVideo()
	down := errors.New("websocket down")
	eng.sendCallNode = func(context.Context, waBinary.Node) error { return down }
	if err := call.RejectVideo(); !errors.Is(err, down) {
		t.Fatalf("error = %v, want the send error", err)
	}
	sent := recordCallNodes(eng)
	if err := call.RejectVideo(); err != nil || len(*sent) != 1 {
		t.Fatalf("retry = %v with %d stanzas, want 1", err, len(*sent))
	}
}

// A phone withdraws its request with state 0 after 5 seconds; answering it later must fail.
func TestWithdrawnVideoRequestCannotBeAnswered(t *testing.T) {
	for _, state := range []int{signaling.VideoStateDisabled, signaling.VideoStateStopped, signaling.VideoStateUpgradeCancel} {
		eng, call, sent := voiceCallAskedForVideo()
		eng.onVideoStanza(videoStateNode(state))
		if err := call.AcceptVideo(); err == nil {
			t.Errorf("AcceptVideo succeeded after the peer sent state %d", state)
		}
		if err := call.RejectVideo(); err == nil {
			t.Errorf("RejectVideo succeeded after the peer sent state %d", state)
		}
		if len(*sent) != 0 {
			t.Errorf("sent %d stanzas after the peer sent state %d", len(*sent), state)
		}
	}
}
