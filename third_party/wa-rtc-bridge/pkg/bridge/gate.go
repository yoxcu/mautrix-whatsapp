package bridge

import "sync/atomic"

// Gate admits one call at a time, in either direction (one WhatsApp session, one
// call): an incoming voice call or an outgoing one. Other offers while a call is
// active, and video offers, are not bridged: not rejected, they keep ringing on the
// phones (m3-plan §1). The zero Gate is open; it is safe from any goroutine.
type Gate struct{ busy atomic.Bool }

// Admit reports whether an offer (video or not) or an outgoing call (video false)
// becomes the call, or why not. An admitted call keeps the gate closed until Release.
func (g *Gate) Admit(video bool) (ok bool, why string) {
	if video {
		return false, "video call: only voice calls are bridged"
	}
	if !g.busy.CompareAndSwap(false, true) {
		return false, "another call is active"
	}
	return true, ""
}

// Release opens the gate after the admitted call.
func (g *Gate) Release() { g.busy.Store(false) }
