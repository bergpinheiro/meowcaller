package meowcaller

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/libsignal/ecc"
	"go.mau.fi/libsignal/keys/identity"
	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/libsignal/util/optional"
	"go.mau.fi/whatsmeow"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/keys"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

// memSignalStore keeps a test device's Signal identities and sessions in memory.
type memSignalStore struct {
	sessions map[string][]byte
}

func (s *memSignalStore) PutIdentity(context.Context, string, [32]byte) error { return nil }
func (s *memSignalStore) DeleteAllIdentities(context.Context, string) error   { return nil }
func (s *memSignalStore) DeleteIdentity(context.Context, string) error        { return nil }
func (s *memSignalStore) IsTrustedIdentity(context.Context, string, [32]byte) (bool, error) {
	return true, nil
}

func (s *memSignalStore) GetSession(_ context.Context, address string) ([]byte, error) {
	return s.sessions[address], nil
}

func (s *memSignalStore) HasSession(_ context.Context, address string) (bool, error) {
	_, ok := s.sessions[address]
	return ok, nil
}

func (s *memSignalStore) GetManySessions(_ context.Context, addresses []string) (map[string][]byte, error) {
	out := make(map[string][]byte, len(addresses))
	for _, address := range addresses {
		out[address] = s.sessions[address]
	}
	return out, nil
}

func (s *memSignalStore) PutSession(_ context.Context, address string, session []byte) error {
	s.sessions[address] = session
	return nil
}

func (s *memSignalStore) PutManySessions(_ context.Context, sessions map[string][]byte) error {
	for address, session := range sessions {
		s.sessions[address] = session
	}
	return nil
}

func (s *memSignalStore) DeleteAllSessions(context.Context, string) error { return nil }

func (s *memSignalStore) DeleteSession(_ context.Context, address string) error {
	delete(s.sessions, address)
	return nil
}

func (s *memSignalStore) MigratePNToLID(context.Context, types.JID, types.JID) error { return nil }

func testEngineWithSignalStore() *engine {
	mem := &memSignalStore{sessions: map[string][]byte{}}
	device := &store.Device{
		Log: waLog.Noop, IdentityKey: keys.NewKeyPair(), RegistrationID: 1,
		Identities: mem, Sessions: mem,
	}
	c := &Client{wa: whatsmeow.NewClient(device, waLog.Noop), log: zerolog.Nop()}
	c.eng = newEngine(c)
	return c.eng
}

// receiveOffer hands eng a 1:1 offer whose callKey a second device encrypted for it, the way
// one arrives from the server.
func receiveOffer(t *testing.T, eng *engine, media ...waBinary.Node) {
	t.Helper()
	ctx := context.Background()
	callee := eng.c.wa.Store
	callee.LID = types.JID{User: "200", Device: 3, Server: types.HiddenUserServer}
	callee.SignedPreKey = callee.IdentityKey.CreateSignedPreKey(1)
	bundle := prekey.NewBundle(
		callee.RegistrationID, uint32(callee.LID.Device), optional.NewEmptyUint32(), callee.SignedPreKey.KeyID,
		nil, ecc.NewDjbECPublicKey(*callee.SignedPreKey.Pub), *callee.SignedPreKey.Signature,
		identity.NewKey(ecc.NewDjbECPublicKey(*callee.IdentityKey.Pub)),
	)
	message, err := proto.Marshal(&waE2E.Message{Call: &waE2E.Call{CallKey: make([]byte, 32)}})
	if err != nil {
		t.Fatalf("marshal callKey: %v", err)
	}
	caller := testEngineWithSignalStore().c.wa.DangerousInternals()
	enc, _, err := caller.EncryptMessageForDevice(ctx, message, callee.LID, bundle, nil, nil)
	if err != nil {
		t.Fatalf("encrypt callKey: %v", err)
	}
	from := types.JID{User: "100", Device: 7, Server: types.HiddenUserServer}
	eng.onOffer(&events.CallOffer{
		BasicCallMeta: types.BasicCallMeta{CallID: "CID", From: from, CallCreator: from, Timestamp: time.Now()},
		Data: &waBinary.Node{
			Tag: "offer", Attrs: waBinary.Attrs{"call-id": "CID", "call-creator": from},
			Content: append([]waBinary.Node{{Tag: "audio", Attrs: waBinary.Attrs{"enc": "opus", "rate": "16000"}}}, append(media, *enc)...),
		},
	})
}

// describeNode writes a stanza as text, attributes sorted and stanza ids left out.
func describeNode(node waBinary.Node, depth int) string {
	keys := make([]string, 0, len(node.Attrs))
	for key := range node.Attrs {
		if key != "id" {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	var out strings.Builder
	out.WriteString(strings.Repeat("  ", depth) + node.Tag)
	for _, key := range keys {
		fmt.Fprintf(&out, " %s=%v", key, node.Attrs[key])
	}
	if content, ok := node.Content.([]byte); ok {
		fmt.Fprintf(&out, " <%x>", content)
	}
	out.WriteString("\n")
	for _, child := range node.GetChildren() {
		out.WriteString(describeNode(child, depth+1))
	}
	return out.String()
}

func answerOffer(t *testing.T, media ...waBinary.Node) (*Call, []string) {
	t.Helper()
	eng := testEngineWithSignalStore()
	var sent []string
	eng.sendCallNode = func(_ context.Context, node waBinary.Node) error {
		sent = append(sent, describeNode(node, 0))
		return nil
	}
	var call *Call
	eng.c.OnIncomingCall(func(incoming *Call) { call = incoming })
	receiveOffer(t, eng, media...)
	if call == nil {
		t.Fatal("OnIncomingCall did not fire")
	}
	if err := call.Answer(); err != nil {
		t.Fatalf("Answer: %v", err)
	}
	return call, sent
}

func assertSent(t *testing.T, sent []string, want ...string) {
	t.Helper()
	if len(sent) != len(want) {
		t.Fatalf("sent %d stanzas, want %d:\n%s", len(sent), len(want), strings.Join(sent, "\n"))
	}
	for i := range want {
		if sent[i] != want[i] {
			t.Errorf("stanza %d:\n%s\nwant:\n%s", i, sent[i], want[i])
		}
	}
}

func TestVoiceOfferIsAnsweredWithoutVideo(t *testing.T) {
	call, sent := answerOffer(t)
	if call.IsVideo() || call.IsSendingVideo() || call.IsReceivingVideo() {
		t.Fatal("a voice call is marked as video")
	}
	assertSent(t, sent, `call to=100:7@lid
  preaccept call-creator=100:7@lid call-id=CID
    audio enc=opus rate=16000
    encopt keygen=2
    capability ver=1 <0105f709e0bb07>
`, `call to=100:7@lid
  accept call-creator=100:7@lid call-id=CID
    audio enc=opus rate=16000
    net medium=2
    encopt keygen=2
    metadata peer_abtest_bucket_id_list=125208,94276
`)
}

func TestVideoOfferIsAnsweredWithVideo(t *testing.T) {
	call, sent := answerOffer(t, waBinary.Node{Tag: "video", Attrs: waBinary.Attrs{"enc": "h.264", "dec": "H264"}})
	if !call.IsVideo() {
		t.Fatal("a video call is not marked as video")
	}
	assertSent(t, sent, `call to=100:7@lid
  preaccept call-creator=100:7@lid call-id=CID
    audio enc=opus rate=16000
    video dec=H264 device_orientation=0 screen_height=0 screen_width=0
    encopt keygen=2
    capability ver=1 <0105f709e0bb13>
`, `call to=100:7@lid
  accept call-creator=100:7@lid call-id=CID
    audio enc=opus rate=16000
    video dec=H264 device_orientation=0
    net medium=2
    encopt keygen=2
    metadata peer_abtest_bucket_id_list=125208,94276
`)
}
