package meowcaller

import "errors"

// ErrUnknownCall is returned by Reject when the call is no longer live.
var ErrUnknownCall = errors.New("meowcaller: unknown call")

// IsGroup reports whether this is a group call. It is false once the call has ended, and a
// 1:1 call can become a group call later.
func (c *Call) IsGroup() bool {
	return c.eng.callIsGroup(c.id)
}

func (e *engine) callIsGroup(callID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	m := e.calls[callID]
	return m != nil && m.group
}
