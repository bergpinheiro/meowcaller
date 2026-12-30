package meowcaller

import (
	"bytes"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
)

func TestOfferElapsedTooLong(t *testing.T) {
	for value, want := range map[string]bool{"": false, "0": false, "90": false, "91": true, "x": false} {
		offer := &waBinary.Node{Tag: "offer", Attrs: waBinary.Attrs{"e": value}}
		if _, got := offerElapsedTooLong(offer.AttrGetter()); got != want {
			t.Errorf("e=%q: too long = %v, want %v", value, got, want)
		}
	}
}

// The offer stops before call-key decryption, which fails here, with no session.
func TestOfferPastTheCallersRingIsNotAnswered(t *testing.T) {
	for elapsed, dropped := range map[string]bool{"0": false, "120": true} {
		var logs bytes.Buffer
		c := &Client{log: zerolog.New(&logs)}
		c.eng = newEngine(c)
		c.eng.onOffer(&events.CallOffer{
			BasicCallMeta: types.BasicCallMeta{From: peerJID(), CallID: "CID", CallCreator: creatorJID()},
			Data:          &waBinary.Node{Tag: "offer", Attrs: waBinary.Attrs{"call-id": "CID", "call-creator": creatorJID(), "e": elapsed}},
		})
		if keyed := strings.Contains(logs.String(), "decrypt callKey failed"); keyed == dropped {
			t.Errorf("offer with e=%s reached call-key decryption: %v, want %v", elapsed, keyed, !dropped)
		}
	}
}
