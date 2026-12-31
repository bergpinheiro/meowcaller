package meowcaller

import (
	"context"
	"errors"
	"fmt"

	"github.com/purpshell/meowcaller/signaling"
)

// RejectVideo declines the peer's pending request to add video to the call. The call goes on
// as it was. It fails when no request is pending; a phone withdraws its own after 5 seconds.
//
// NOT VALIDATED: no live call has seen this answer yet.
func (c *Call) RejectVideo() error {
	e := c.eng
	e.mu.Lock()
	m := e.calls[c.id]
	if m == nil || !m.peerVideoUpgrade {
		e.mu.Unlock()
		return errors.New("meowcaller: no pending peer video upgrade")
	}
	m.peerVideoUpgrade = false
	to, creator := m.from, m.creator
	e.mu.Unlock()

	orientation := 0
	node := signaling.BuildVideoStateWithParams(signaling.VideoStateParams{
		CallID: c.id, To: to, CallCreator: creator, WrapperID: e.nextCallNodeID(),
		State: signaling.VideoStateUpgradeReject, DeviceOrientation: &orientation,
	})
	if err := e.transmitCallNode(context.Background(), node); err != nil {
		e.mu.Lock()
		m.peerVideoUpgrade = true
		e.mu.Unlock()
		return fmt.Errorf("meowcaller: reject video upgrade: %w", err)
	}
	return nil
}
