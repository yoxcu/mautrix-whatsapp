package bridge

import (
	"fmt"
	"slices"
	"strings"

	"github.com/pion/webrtc/v4"

	"wa-rtc-bridge/pkg/lk"
	"wa-rtc-bridge/pkg/logid"
	"wa-rtc-bridge/pkg/media"
	"wa-rtc-bridge/pkg/transcode"
)

// The Matrix camera toward WhatsApp (m7-plan D23, D24, D29): matrixCall is a
// VideoSource. pkg/lk reports every remote camera publication (onCamera), the picker
// chooses the one to forward, and its frames go through the VP8 stage (pkg/transcode)
// into the sink SendVideoTo set, the WhatsApp leg's VideoIn. matrixCall is the only
// writer of that sink's SetVideoActive: false when the forwarded camera goes with no
// other candidate, or when the stage fails; true when a camera is forwarded again.
// Nothing at wiring or at ConnectMedia: no camera yet is no off (D40), and the frames
// decide when our camera is on (M5). The SDK's callbacks must not call the room, so one
// goroutine (cameras) applies what they decided, in order.

// candidate is one remote VP8 camera publication as the picker sees it.
type candidate struct {
	ev    lk.CameraEvent // its CameraPublished, for the forwarding line
	muted bool
}

// picker is D24's rule: the first unmuted camera is forwarded, and stays forwarded until
// it mutes, is unpublished or its participant leaves; then the oldest other unmuted one,
// else none. A camera that unmutes while another is forwarded waits. Only VP8 cameras
// are candidates (D22): onCamera never adds another. A pure type, under matrixCall.mu.
type picker struct {
	cams []candidate // oldest first
	fwd  string      // the forwarded camera's SID; "" = none
	// gen counts the changes of fwd: a camera unpublished and published again under its
	// SID (pkg/lk after an SDK restart that ran OnRestarting) is a new publication, to be
	// subscribed again even if no one saw the moment it was not forwarded.
	gen int
	// switches counts the hand-overs from one camera to another (MatrixStats), since
	// matrixCall's previous Stats.
	switches int
}

// event applies one camera event and picks again.
func (p *picker) event(ev lk.CameraEvent) {
	before := p.fwd
	defer func() {
		if p.fwd != before {
			p.gen++
			if before != "" && p.fwd != "" {
				p.switches++
			}
		}
	}()
	i := p.index(ev.SID)
	switch {
	case ev.Kind == lk.CameraPublished && i < 0:
		p.cams = append(p.cams, candidate{ev: ev, muted: ev.Muted})
	case i < 0:
	case ev.Kind == lk.CameraUnpublished:
		p.cams = slices.Delete(p.cams, i, i+1)
	default:
		p.cams[i].muted = ev.Kind == lk.CameraMuted
	}
	if i := p.index(p.fwd); i >= 0 && !p.cams[i].muted {
		return // sticky
	}
	p.fwd = ""
	if i := slices.IndexFunc(p.cams, func(c candidate) bool { return !c.muted }); i >= 0 {
		p.fwd = p.cams[i].ev.SID
	}
}

// index is the position of the camera sid in cams, -1 if it is none.
func (p *picker) index(sid string) int {
	return slices.IndexFunc(p.cams, func(c candidate) bool { return c.ev.SID == sid })
}

// vp8Stage is the part of *transcode.Stage a call uses.
type vp8Stage interface {
	Write(f media.VP8Frame)
	RequestIDR()
	Take() transcode.Stats
	Close()
}

// onCamera is lk.Options.OnCamera, on an SDK goroutine with the room's lock held: it
// logs, picks and wakes cameras, nothing more.
func (c *matrixCall) onCamera(ev lk.CameraEvent) {
	log := c.log.With().Str("identity", logid.Mask(ev.Identity)).Str("track_sid", ev.SID).Logger()
	if ev.Kind == lk.CameraPublished && !strings.EqualFold(ev.Codec, webrtc.MimeTypeVP8) {
		log.Warn().Str("codec", ev.Codec).Msg("Matrix camera not forwarded: its codec is not VP8")
		return
	}
	c.mu.Lock()
	known := c.pick.index(ev.SID) >= 0 // a VP8 camera
	before := c.forwarded()
	c.pick.event(ev)
	after := c.forwarded()
	switch {
	case after != "":
		c.off = false
	case before != "":
		c.off = true
	}
	var fwd lk.CameraEvent
	if after != before && after != "" {
		fwd = c.pick.cams[c.pick.index(after)].ev
	}
	c.mu.Unlock()
	switch {
	case !known:
	case ev.Kind == lk.CameraMuted:
		log.Info().Msg("Matrix camera muted")
	case ev.Kind == lk.CameraUnmuted:
		log.Info().Msg("Matrix camera unmuted")
	case ev.Kind == lk.CameraUnpublished:
		log.Info().Msg("Matrix camera ended")
	}
	if fwd.SID != "" {
		c.log.Info().Str("identity", logid.Mask(fwd.Identity)).Str("track_sid", fwd.SID).Str("codec", fwd.Codec).
			Strs("layers", layerStrings(fwd.Layers)).Msg("forwarding a Matrix camera")
	}
	c.wake()
}

// forwarded is the camera whose frames go to the stage: the picker's, none once the
// stage failed. c.mu must be held.
func (c *matrixCall) forwarded() string {
	if c.failed {
		return ""
	}
	return c.pick.fwd
}

// wake makes cameras run once more; it never blocks.
func (c *matrixCall) wake() {
	select {
	case c.kick <- struct{}{}:
	default:
	}
}

// cameras applies the forwarded camera and our camera state until stop is closed. The
// camera no longer forwarded is paused before the new one is subscribed (D23: at
// MEDIUM, its first frame a key frame), so no frame of the old one comes after the
// new one's (PauseCamera returns once the frame in hand is done). The sink is told each
// change of our camera state, and a new sink an off it missed.
func (c *matrixCall) cameras() {
	defer c.camerasDone.Done()
	subscribed, gen, told := "", 0, true // nothing subscribed; a sink knows of no off
	for {
		select {
		case <-c.kick:
		case <-c.stop:
			return
		}
		c.mu.Lock()
		sid, on, fresh := c.forwarded(), !c.off, c.fresh
		changed := sid != subscribed || sid != "" && c.pick.gen != gen
		gen, c.fresh = c.pick.gen, false
		c.mu.Unlock()
		if changed {
			if subscribed != "" {
				c.lk.PauseCamera(subscribed)
			}
			if sid != "" {
				c.lk.SubscribeCamera(sid, func(f media.VP8Frame) { c.cameraFrame(sid, f) })
			}
			subscribed = sid
		}
		if fresh {
			told = true
		}
		if on != told {
			c.toWA.SetVideoActive(on)
			told = on
		}
	}
}

// cameraFrame is one frame of the camera sid, on its reader's goroutine. It goes to the
// stage while sid is forwarded and a sink is set: nothing is transcoded for a leg that
// is not wired yet (D23), and the stage starts at the first key frame after that.
func (c *matrixCall) cameraFrame(sid string, f media.VP8Frame) {
	c.mu.Lock()
	s := c.vp8
	if !c.sink || sid != c.forwarded() {
		s = nil
	}
	c.mu.Unlock()
	if s != nil {
		s.Write(f)
	}
}

// cameraKeyframe is the stage's needKey: a PLI for the forwarded camera (D25). It runs
// inside the stage's Write, on the camera reader's goroutine.
func (c *matrixCall) cameraKeyframe() {
	c.mu.Lock()
	sid := c.forwarded()
	c.mu.Unlock()
	if sid != "" {
		c.lk.CameraKeyframe(sid)
	}
}

// cameraFailed is the stage's failed (it logged the Error): no picture for the rest of
// the call, so our camera is off and nothing is forwarded any more (D29, M6).
func (c *matrixCall) cameraFailed() {
	c.mu.Lock()
	c.failed, c.off = true, true
	c.mu.Unlock()
	c.wake()
}

// SendVideoTo implements VideoSource: the stage's picture goes to sink (the WhatsApp
// leg's VideoIn) from now on; nil drops it. Inbound sets it at setup, outbound at the
// callee's accept, Disconnect clears it.
func (c *matrixCall) SendVideoTo(sink media.VideoSink) {
	c.toWA.Set(sink)
	c.mu.Lock()
	c.sink, c.fresh = sink != nil, true
	c.mu.Unlock()
	c.wake()
}

// RequestKeyframe implements VideoSource: WhatsApp wants an IDR, which the stage makes
// itself (D25). Nothing to do before ConnectMedia built it, or under VideoNone.
func (c *matrixCall) RequestKeyframe() {
	if s := c.loadVP8(); s != nil {
		s.RequestIDR()
	}
}

// layerStrings is a camera's simulcast layers as the logs show them: "640x360@500k".
func layerStrings(layers []lk.Layer) []string {
	s := make([]string, len(layers))
	for i, l := range layers {
		s[i] = fmt.Sprintf("%dx%d@%dk", l.Width, l.Height, l.Bitrate/1000)
	}
	return s
}
