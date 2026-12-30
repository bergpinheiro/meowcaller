package meowcaller

import (
	"context"
	"os"
	"testing"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

// Calls answered by the other tests must not reach the end of their grace while a later
// test runs.
func TestMain(m *testing.M) {
	relayArrivalGrace = time.Hour
	os.Exit(m.Run())
}

func shortRelayArrivalGrace(t *testing.T) {
	t.Helper()
	grace := relayArrivalGrace
	relayArrivalGrace = 200 * time.Millisecond
	t.Cleanup(func() { relayArrivalGrace = grace })
}

// answeredWithoutRelay is a side of the loopback call answered with relay data rd in place.
func answeredWithoutRelay(t *testing.T, outgoing bool, rd *relayData) (call *Call, ended chan string, sent chan waBinary.Node) {
	t.Helper()
	ours, contact := newVoiceCall(t, newVoiceRelay(t))
	call = ours
	if outgoing {
		call = contact
	}
	ended, sent = make(chan string, 4), make(chan waBinary.Node, 16)
	call.OnEnd(func(reason string) { ended <- reason })
	call.eng.sendCallNode = func(_ context.Context, node waBinary.Node) error { sent <- node; return nil }
	call.eng.calls["CID"].relay = rd
	if outgoing {
		call.eng.onAccept(&events.CallAccept{BasicCallMeta: types.BasicCallMeta{CallID: "CID", From: call.peer}})
	} else if err := call.Answer(); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	return call, ended, sent
}

func TestAnsweredCallWithNoUsableRelayEnds(t *testing.T) {
	shortRelayArrivalGrace(t)
	for name, rd := range map[string]*relayData{
		"no relay":                 nil,
		"relay without endpoints":  {},
		"endpoint with no address": {endpoints: []relayEndpoint{{relayName: "relay0"}}},
	} {
		for _, outgoing := range []bool{false, true} {
			call, ended, sent := answeredWithoutRelay(t, outgoing, rd)
			if call.State() != CallPhaseConnecting {
				t.Fatalf("%s, outgoing=%v: call is %v, want it to wait for a relay first", name, outgoing, call.State())
			}
			select {
			case reason := <-ended:
				if reason != "media_lost" {
					t.Fatalf("%s, outgoing=%v: ended with %q, want media_lost", name, outgoing, reason)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("%s, outgoing=%v: the call stayed on connecting", name, outgoing)
			}
			told := false
			for deadline := time.After(2 * time.Second); !told; {
				select {
				case node := <-sent:
					told = findChild(&node, "terminate") != nil
				case <-deadline:
					t.Fatalf("%s, outgoing=%v: the peer was not told", name, outgoing)
				}
			}
		}
	}
}

func TestAnsweredCallIsKeptWhenItsRelayArrivesInTime(t *testing.T) {
	shortRelayArrivalGrace(t)
	r := newVoiceRelay(t)
	ours, contact := newVoiceCall(t, r)
	rd := ours.eng.calls["CID"].relay
	ours.eng.calls["CID"].relay = nil
	oursHears, contactHears := startVoice(t, ours, contact)
	ours.eng.mu.Lock()
	ours.eng.calls["CID"].relay = rd
	ours.eng.mu.Unlock()
	ours.eng.maybeStartMedia("CID")

	waitMoreVoice(t, "voice", oursHears, contactHears)
	time.Sleep(2 * relayArrivalGrace)
	if ours.State() != CallPhaseActive {
		t.Fatalf("call is %v, want it kept", ours.State())
	}
}

func TestAnsweredCallIsKeptWhileItsRelayIsSlowToAnswer(t *testing.T) {
	shortRelayArrivalGrace(t)
	r := newSilentVoiceRelay(t)
	ours, contact := newVoiceCall(t, r)
	oursHears, contactHears := startVoice(t, ours, contact)
	time.Sleep(4 * relayArrivalGrace)
	if ours.State() != CallPhaseConnecting {
		t.Fatalf("call is %v, want it still connecting to its relay", ours.State())
	}
	close(r.answer)
	waitMoreVoice(t, "voice", oursHears, contactHears)
}

func TestRelayArrivalGuardLeavesOtherCallsAlone(t *testing.T) {
	shortRelayArrivalGrace(t)
	for name, change := range map[string]func(e *engine, m *engineCall){
		"became a group call":      func(_ *engine, m *engineCall) { m.group = true },
		"replaced by another call": func(e *engine, m *engineCall) { other := *m; e.calls["CID"] = &other },
		"media already running":    func(_ *engine, m *engineCall) { m.started = true },
	} {
		call, ended, _ := answeredWithoutRelay(t, false, nil)
		call.eng.mu.Lock()
		change(call.eng, call.eng.calls["CID"])
		call.eng.mu.Unlock()
		select {
		case reason := <-ended:
			t.Fatalf("%s: ended with %q", name, reason)
		case <-time.After(4 * relayArrivalGrace):
		}
	}
}
