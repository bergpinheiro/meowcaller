package meowcaller

import (
	"context"
	"fmt"

	"github.com/purpshell/meowcaller/signaling"
	"go.mau.fi/whatsmeow/types"
)

// terminateTargets returns where a terminate for c goes: the call scope of a group call, the
// answering peer, or every device the offer rang while an outgoing 1:1 call still rings.
func (e *engine) terminateTargets(c *Call) ([]types.JID, types.JID) {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/4ad6d76205c815f65953dfeb5f4bf0c59ce555bc/src/voip/facade.rs#L4121-L4147
	e.mu.Lock()
	defer e.mu.Unlock()
	m := e.calls[c.id]
	if m == nil {
		return []types.JID{c.peer}, c.peer
	}
	if !m.group && m.direction == CallDirectionOutgoing && len(m.rungDevices) > 0 {
		return append([]types.JID(nil), m.rungDevices...), m.creator
	}
	return []types.JID{m.from}, m.creator
}

// hangupDevices ends a call and terminates it on every target. It fails only when none of
// them could be told.
func (e *engine) hangupDevices(callID string, targets []types.JID, creator types.JID) error {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/4ad6d76205c815f65953dfeb5f4bf0c59ce555bc/src/voip/facade.rs#L5181-L5223
	e.finishCall(callID, "hangup")
	notified := 0
	var failure error
	for _, to := range targets {
		term := signaling.BuildTerminate(&signaling.TerminateParams{CallID: callID, To: to, CallCreator: creator})
		term.Attrs["id"] = e.nextCallNodeID()
		if err := e.transmitCallNode(context.Background(), term); err != nil {
			if failure == nil {
				failure = err
			}
			continue
		}
		notified++
	}
	if failure == nil {
		return nil
	}
	if notified == 0 {
		return fmt.Errorf("send terminate: %w", failure)
	}
	e.c.log.Warn().Err(failure).Str("call_id", callID).Int("notified", notified).
		Int("unconfirmed", len(targets)-notified).Msg("terminate reached only some of the rung devices")
	return nil
}

// markDeviceBusy records a busy or enc reject from a device an outgoing 1:1
// offer rang, and reports whether every rung device has now sent one.
func (e *engine) markDeviceBusy(callID string, device types.JID) bool {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/694e8185d12493f7f3d5f09082e647da8b0f91ec/src/voip/direct_ingress.rs#L506-L520
	// Deviation: the reference keeps ringing after every rung device is busy, until the server ends the call.
	e.mu.Lock()
	m := e.calls[callID]
	if m == nil || m.group || m.direction != CallDirectionOutgoing || len(m.rungDevices) == 0 {
		e.mu.Unlock()
		e.c.log.Debug().Str("call_id", callID).Msg("per-device reject with no rung devices left to ring; nothing to count")
		return false
	}
	if !containsDevice(m.rungDevices, device) {
		e.mu.Unlock()
		e.c.log.Debug().Str("call_id", callID).Str("from", device.String()).
			Msg("per-device reject from a device the offer did not ring; not counted")
		return false
	}
	if !containsDevice(m.busyDevices, device) {
		m.busyDevices = append(m.busyDevices, device)
	}
	rung, busy := len(m.rungDevices), 0
	for _, dev := range m.rungDevices {
		if containsDevice(m.busyDevices, dev) {
			busy++
		}
	}
	e.mu.Unlock()
	e.c.log.Debug().Str("call_id", callID).Int("busy_devices", busy).Int("rung_devices", rung).Msg("per-device reject counted")
	return busy == rung
}

// containsDevice reports whether devices holds jid's device, whatever its agent.
func containsDevice(devices []types.JID, jid types.JID) bool {
	// Source of truth: https://github.com/oxidezap/whatsapp-rust/blob/694e8185d12493f7f3d5f09082e647da8b0f91ec/src/voip/direct_ingress.rs#L626-L628
	for _, dev := range devices {
		if dev.User == jid.User && dev.Server == jid.Server && dev.Device == jid.Device {
			return true
		}
	}
	return false
}
