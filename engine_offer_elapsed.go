package meowcaller

import (
	"strconv"

	waBinary "go.mau.fi/whatsmeow/binary"
)

// maxOfferElapsedSeconds is the caller's own ring timeout.
const maxOfferElapsedSeconds = 90

// offerElapsedTooLong reports the server-computed age of an <offer> replayed from the
// offline queue on reconnect (its `e` attribute, 0 on live delivery, so immune to local
// clock skew) and whether the caller has already stopped ringing. The terminate of such
// an offer is right behind it in the same backlog; ringing it just races the terminate.
func offerElapsedTooLong(offer *waBinary.AttrUtility) (seconds int, tooLong bool) {
	// Source of truth: https://github.com/purpshell/meowcaller/pull/26
	seconds, err := strconv.Atoi(offer.OptionalString("e"))
	return seconds, err == nil && seconds > maxOfferElapsedSeconds
}
