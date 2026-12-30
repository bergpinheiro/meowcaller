package meowcaller

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/purpshell/meowcaller/stun"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

const groupRelayToken = "group-token"

// groupUpgrade is the group_update that turns the loopback call into a group call. The one
// captured from WhatsApp carries a relay; the parser also takes one without it.
func groupUpgrade(withRelay bool, relays ...*voiceRelay) *waBinary.Node {
	self := types.JID{User: "100000000000001", Device: 1, Server: types.HiddenUserServer}
	contact := types.JID{User: "200000000000002", Server: types.HiddenUserServer}
	added := types.JID{User: "300000000000003", Server: types.HiddenUserServer}
	info := waBinary.Node{Tag: "group_info", Attrs: waBinary.Attrs{
		"call-id": "CID", "call-creator": contact, "transaction-id": "16", "media": "audio", "connected-limit": "32",
	}}
	var users []waBinary.Node
	for i, jid := range []types.JID{self, contact, added} {
		users = append(users, waBinary.Node{
			Tag: "user", Attrs: waBinary.Attrs{"jid": jid.ToNonAD(), "state": "connected"},
			Content: []waBinary.Node{{Tag: "device", Attrs: waBinary.Attrs{"jid": jid, "pid": fmt.Sprint(i + 1)}}},
		})
	}
	info.Content = users
	content := []waBinary.Node{info}
	if withRelay {
		children := []waBinary.Node{
			{Tag: "key", Content: []byte("Z3JvdXA=")},
			{Tag: "token", Attrs: waBinary.Attrs{"id": "0"}, Content: []byte(groupRelayToken)},
		}
		for _, ep := range relayDataFor(relays...).endpoints {
			children = append(children, waBinary.Node{
				Tag: "te2", Attrs: waBinary.Attrs{"relay_id": "0", "token_id": "0", "auth_token_id": "0", "relay_name": ep.relayName},
				Content: binary.BigEndian.AppendUint16([]byte{127, 0, 0, 1}, ep.addresses[0].port),
			})
		}
		content = append(content, waBinary.Node{
			Tag: "relay", Attrs: waBinary.Attrs{"transaction-id": "1", "uuid": "relay", "participant_uuid": "participant"}, Content: children,
		})
	}
	return &waBinary.Node{
		Tag: "call", Attrs: waBinary.Attrs{"from": types.NewJID("CID", "call"), "id": "UPGRADE", "t": "1"},
		Content: []waBinary.Node{{
			Tag: "group_update", Attrs: waBinary.Attrs{"call-id": "CID", "call-creator": contact}, Content: content,
		}},
	}
}

// allocatesSince sorts the allocates r received after the first from: made for r itself,
// for r with the group token, and for another relay.
func (r *voiceRelay) allocatesSince(from int) (own, group, foreign int) {
	ep := relayDataFor(r).endpoints[0].addresses[0]
	mine, _ := stun.EncodeXorRelayEndpoint(ep.ipv4, ep.port)
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, packet := range r.allocates[min(from, len(r.allocates)):] {
		switch {
		case !bytes.Contains(packet, mine[:]):
			foreign++
		case bytes.Contains(packet, []byte(groupRelayToken)):
			group++
		default:
			own++
		}
	}
	return own, group, foreign
}

func (r *voiceRelay) allocateCount() int {
	own, group, foreign := r.allocatesSince(0)
	return own + group + foreign
}

func TestGroupUpgradeKeepsEachRelayOnItsOwnAllocate(t *testing.T) {
	for _, withRelay := range []bool{false, true} {
		preferred, fast := newSilentVoiceRelay(t), newVoiceRelay(t)
		ours, _ := newVoiceCall(t, preferred, fast)
		if err := ours.Answer(); err != nil {
			t.Fatalf("Answer: %v", err)
		}
		waitVoice(t, "the first relay", func() bool { return fast.connected() == 1 })
		close(preferred.answer)
		waitVoice(t, "the preferred relay to join and be refreshed", func() bool { return preferred.allocateCount() >= 2 })

		before := preferred.allocateCount()
		ours.eng.onUnknownCallEvent(groupUpgrade(withRelay, preferred, fast))
		if _, ok := ours.GroupState(); !ok {
			t.Fatal("the call did not become a group call")
		}
		waitVoice(t, "the preferred relay to be refreshed as a group call", func() bool { return preferred.allocateCount() >= before+3 })
		own, group, foreign := preferred.allocatesSince(before)
		if foreign != 0 {
			t.Fatalf("relay in the update=%v: the primary relay got %d allocates made for another relay", withRelay, foreign)
		}
		if withRelay && group == 0 || !withRelay && own == 0 {
			t.Fatalf("relay in the update=%v: the primary relay got %d of its own allocates and %d of the group", withRelay, own, group)
		}
	}
}

func TestGroupUpgradeWhileDiallingAllocatesOnTheRelayThatAnswered(t *testing.T) {
	preferred, fast := newSilentVoiceRelay(t), newSilentVoiceRelay(t)
	ours, _ := newVoiceCall(t, preferred, fast)
	open := trackSocketsTo(ours, fast)
	if err := ours.Answer(); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	waitVoice(t, "the relays to be dialled", func() bool { return open.Load() == 1 })
	ours.eng.onUnknownCallEvent(groupUpgrade(true, preferred, fast))
	if err := ours.eng.installGroupEpoch("CID", 16, bytes.Repeat([]byte{7}, 32)); err != nil {
		t.Fatalf("group key: %v", err)
	}
	close(fast.answer)
	waitVoice(t, "the relay that answered to be allocated and refreshed", func() bool { return fast.allocateCount() >= 3 })
	close(preferred.answer)
	waitVoice(t, "the preferred relay to join", func() bool { return preferred.connected() == 1 })
	joined := fast.allocateCount()
	waitVoice(t, "the group allocation to go on being refreshed", func() bool {
		_, group, foreign := fast.allocatesSince(joined)
		return group >= 2 || foreign > 0
	})
	if _, group, foreign := fast.allocatesSince(0); foreign != 0 || group == 0 {
		t.Fatalf("the relay holding the group allocation got %d group allocates and %d made for another relay", group, foreign)
	}
}
