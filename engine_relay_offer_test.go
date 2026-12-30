package meowcaller

import (
	"context"
	"testing"

	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
)

func relayProbe(relay, attr, latency string) *events.CallRelayLatency {
	return &events.CallRelayLatency{
		BasicCallMeta: types.BasicCallMeta{From: peerJID(), CallCreator: creatorJID(), CallID: "CID"},
		Data: &waBinary.Node{Tag: "relaylatency", Content: []waBinary.Node{
			{Tag: "te", Attrs: waBinary.Attrs{"relay_name": relay, attr: latency}, Content: []byte{198, 51, 100, 7, 0x0d, 0x96}},
		}},
	}
}

// The media fanout joins every relay of the offer, so each of them is echoed with the
// caller's own value; one outside the offer is not.
func TestCallerProbesAreEchoedForEveryOfferedRelayOnly(t *testing.T) {
	for _, group := range []bool{false, true} {
		eng := newEngine(&Client{})
		eng.echoOfferedRelays = true
		eng.calls["CID"] = &engineCall{direction: CallDirectionIncoming, group: group, from: peerJID(), creator: creatorJID(), relay: ownOffer()}
		var echoed []waBinary.Attrs
		eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
			echoed = append(echoed, findChild(&node, "relaylatency").GetChildren()[0].Attrs)
			return nil
		}

		eng.onRelayLatency(relayProbe("sof2c01", "latency", "33554450"))
		eng.onRelayLatency(relayProbe("vie1c01", "latency", "33554440"))
		eng.onRelayLatency(relayProbe("prg1c01", "xlatency", "33554463"))

		if len(echoed) != 2 {
			t.Fatalf("group=%v: echoed %v, want the two relays of the offer", group, echoed)
		}
		if echoed[0]["relay_name"] != "sof2c01" || echoed[0]["latency"] != "33554450" {
			t.Fatalf("group=%v: first echo %v, want sof2c01 at 33554450", group, echoed[0])
		}
		if echoed[1]["relay_name"] != "prg1c01" || echoed[1]["xlatency"] != "33554463" {
			t.Fatalf("group=%v: second echo %v, want prg1c01 with xlatency 33554463", group, echoed[1])
		}
		if _, has := echoed[1]["latency"]; has {
			t.Fatalf("group=%v: %v carries a latency for a cross-region relay", group, echoed[1])
		}
	}
}

func TestFanoutTargetsStartAtThePrimaryAndSkipRepeatedAddresses(t *testing.T) {
	at := func(name, ip string) relayEndpoint {
		return relayEndpoint{relayName: name, addresses: []relayAddress{{ipv4: ip, port: 3478}}}
	}
	eps := []relayEndpoint{at("a", "192.0.2.1"), at("b", "192.0.2.2"), {relayName: "none"}, at("again", "192.0.2.1"), at("c", "192.0.2.3")}
	var names []string
	for _, ep := range distinctRelays(&eps[1], eps) {
		names = append(names, ep.relayName)
	}
	if len(names) != 3 || names[0] != "b" || names[1] != "a" || names[2] != "c" {
		t.Fatalf("fanout targets %v, want [b a c]", names)
	}
}

func TestNewClientEchoesTheOfferedRelays(t *testing.T) {
	if !NewClient(whatsmeow.NewClient(&store.Device{}, waLog.Noop)).eng.echoOfferedRelays {
		t.Fatal("a client answers with a single relay although its media joins every offered one")
	}
}
