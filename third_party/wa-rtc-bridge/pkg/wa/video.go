package wa

import (
	"sync"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/signaling"

	"wa-rtc-bridge/pkg/media"
)

// The Leg's video (m6-plan §4.4): it receives the peer's H.264 access units and passes
// them on to SendVideoTo's sink with the peer's camera state, and it owns our camera
// toward WhatsApp (D18). It sends no video: wa-test's sender uses Call() (D19).

// Camera is what the Leg does with our camera toward WhatsApp when the peer's video
// comes on: at the media start of a video call, and after each accepted switch to video
// (D18). We send no picture, so the phone should not wait for one.
type Camera int

const (
	CameraMute Camera = iota // SetVideoEnabled(false) (state 0)
	CameraStop               // StopVideo() (state 6)
	CameraNone               // nothing
	CameraOn                 // wa-test with a clip: SetVideoEnabled(true) after an accepted switch
)

// DefaultCamera is every Leg's mode until SetCamera. S0 block 1a (m6-plan §10) picked it:
// after mute the phone switches the call to voice; after stop and none it keeps the video,
// and stop shows our avatar.
const DefaultCamera = CameraStop

func (c Camera) String() string {
	switch c {
	case CameraMute:
		return "mute"
	case CameraStop:
		return "stop"
	case CameraNone:
		return "none"
	case CameraOn:
		return "on"
	}
	return "unknown"
}

// SetCamera sets the camera mode, before Answer or right after DialWith: a video call's
// mode is applied when its media starts (meowcaller's OnReady).
func (l *Leg) SetCamera(c Camera) {
	l.vmu.Lock()
	l.camera = c
	l.vmu.Unlock()
}

// RefuseVideo is bridge.VideoSource's, before Answer or right after DialWith: the call
// takes no video, so the camera mode is CameraMute, after which the phone turns the call
// to voice (docs/m6.md block 1a), also after each switch to video the leg accepts.
func (l *Leg) RefuseVideo() { l.SetCamera(CameraMute) }

// SendVideoTo makes sink the destination of the peer's video from the next frame on;
// nil = drop (bridge.VideoSource).
func (l *Leg) SendVideoTo(sink media.VideoSink) { l.video.Set(sink) }

// RequestKeyframe asks the phone for an IDR: meowcaller sends a PLI with the next video
// packet (throttled to one per 300 ms). It never blocks; SDK goroutines call it.
func (l *Leg) RequestKeyframe() {
	if err := l.call.RequestPeerKeyframe(); err != nil {
		l.log.Debug().Err(err).Msg("keyframe request not passed on") // the call has ended
		return
	}
	l.vmu.Lock()
	l.vrx.KeyframeRequests++
	l.vmu.Unlock()
}

// VideoStats returns the video counters since the previous call; the times, the last
// values, VideoCall and Upgrades are kept (media.VideoRxStats.Kept). One taker per Leg.
func (l *Leg) VideoStats() media.VideoRxStats {
	l.vmu.Lock()
	defer l.vmu.Unlock()
	s := l.vrx
	l.vrx = s.Kept()
	return s
}

// videoFrame is meowcaller's OnParticipantVideoFrame, on its media loop, for each of
// the peer's access units (owned by us) at now: it counts, logs the start and each
// change of orientation and passes the frame on. Nothing here blocks.
func (l *Leg) videoFrame(now time.Time, f meowcaller.ParticipantVideoFrame) {
	key := media.KeyFrame(f.AccessUnit)
	l.vmu.Lock()
	s := &l.vrx
	first := s.First.IsZero()
	if first {
		s.First = now
	} else {
		s.MaxGap = max(s.MaxGap, now.Sub(s.Last))
	}
	if key {
		if s.FirstKey.IsZero() {
			s.FirstKey = now
		}
		s.KeyFrames++
	}
	s.Last = now
	s.Frames++
	s.Bytes += len(f.AccessUnit)
	s.RTPOrientation = f.Orientation
	o := orientation(f.Orientation, s.StanzaOrientation)
	turned := !first && o != s.Orientation
	s.Orientation = o
	stanza := s.StanzaOrientation
	l.vmu.Unlock()

	if first {
		l.log.Info().Uint32("ssrc", f.SSRC).Bool("key", key).Int("orientation", o).Msg("whatsapp video started")
	} else if turned {
		l.log.Info().Int("orientation", o).Int("rtp", f.Orientation).Int("stanza", stanza).
			Msg("whatsapp video orientation")
	}
	l.video.WriteVideo(media.VideoFrame{AU: f.AccessUnit, RTPTime: f.RTPTimestamp, At: now, Orientation: o})
}

// turns maps WhatsApp's per-packet orientation value (0-3) to media.VideoFrame.Orientation's
// clockwise quarter turns. docs/m6.md block 1b (m6-plan §14.2) measured it: an upright
// phone sends 1 and its frames need a counter-clockwise turn, landscape left sends 0 and
// needs none, landscape right sends 2 and needs a half turn; 3 (upside down) follows.
// pkg/rotate's filters follow from the meaning and never change.
var turns = [4]int{0, 3, 2, 1}

// stanzaRTP converts the stanza's device_orientation to the per-packet scale, as block 1b
// measured it: upright 1, landscape left 2, landscape right 4. Unmeasured values are
// missing, and orientation reads them as unknown.
var stanzaRTP = map[int]int{1: 1, 2: 0, 4: 2}

// orientation is the Leg's best value for a frame (m6-plan F22), in quarter turns: the
// per-packet RTP value when the phone sends one, else the last stanza's
// device_orientation, else -1 (also for a value outside 0-3 or a stanza value block 1b
// did not see). The one place that converts WhatsApp's values (V2).
func orientation(rtp, stanza int) int {
	v := rtp
	if v < 0 {
		var ok bool
		if v, ok = stanzaRTP[stanza]; !ok {
			return -1
		}
	}
	if v >= len(turns) {
		return -1
	}
	return turns[v]
}

// videoState is meowcaller's OnVideoState, on whatsmeow's event goroutine, for each
// <video> state stanza of the peer: it counts, passes the camera state on and queues
// the acceptance of a switch to video. It sends nothing itself.
func (l *Leg) videoState(s meowcaller.VideoState) {
	l.log.Info().Bool("active", s.Active).Bool("upgrade", s.Upgrade).Int("orientation", s.Orientation).
		Int("raw", s.Raw).Msg("whatsapp peer video state")
	on, known := peerCameraOn(s.Raw)
	l.vmu.Lock()
	l.vrx.States++
	l.vrx.LastRaw = s.Raw
	if s.Orientation >= 0 { // -1: this stanza carries none; keep the last real value
		l.vrx.StanzaOrientation = s.Orientation
	}
	if known && !on {
		l.vrx.CameraOff = true
	}
	l.vmu.Unlock()
	if known {
		// Before any later frame: the sink sees the stanza's state ahead of the IDR that
		// follows a camera-on.
		l.video.SetVideoActive(on)
	}
	if s.Upgrade {
		l.stanzas.add(func() { l.acceptUpgrade(time.Now()) })
	}
}

// peerCameraOn is what a state stanza from the peer says about its camera (D17): off for
// 0 (disabled) and 6 (stopped); on for 1 (enabled), 3 and 11 (its switch to video, which
// after a 6 may come instead of a 1) and 4 (it accepted video); known false for the rest
// (5 reject, 8 cancel). meowcaller's Active alone is false for 3, 4 and 11.
func peerCameraOn(raw int) (on, known bool) {
	switch raw {
	case signaling.VideoStateDisabled, signaling.VideoStateStopped:
		return false, true
	case signaling.VideoStateEnabled, signaling.VideoStateUpgradeRequest, signaling.VideoStateUpgradeRequestV2,
		signaling.VideoStateUpgradeAccept:
		return true, true
	}
	return false, false
}

// acceptUpgrade takes the peer's switch from voice to video (at now, on the stanza
// goroutine), then applies the camera mode.
func (l *Leg) acceptUpgrade(now time.Time) {
	if err := l.call.AcceptVideo(); err != nil {
		l.log.Error().Err(err).Msg("accepting the peer's switch to video failed")
		return
	}
	l.vmu.Lock()
	l.vrx.Upgrades++
	l.vmu.Unlock()
	l.log.Info().Msg("accepted the peer's switch to video")
	l.videoOn(now, true)
}

// videoOn marks the peer's video as able to start at now (the verdict's start) and
// applies the camera mode: right away after an accepted switch (upgrade, already on the
// stanza goroutine), else queued (OnReady runs on meowcaller's goroutine).
func (l *Leg) videoOn(now time.Time, upgrade bool) {
	l.vmu.Lock()
	if l.vrx.VideoOn.IsZero() {
		l.vrx.VideoOn = now
	}
	l.vmu.Unlock()
	if upgrade {
		l.applyCamera(true)
	} else {
		l.stanzas.add(func() { l.applyCamera(false) })
	}
}

// applyCamera sends the camera mode's stanza, on the stanza goroutine; upgrade = after
// an accepted switch.
func (l *Leg) applyCamera(upgrade bool) {
	l.vmu.Lock()
	c := l.camera
	l.vmu.Unlock()
	var err error
	switch c {
	case CameraMute:
		err = l.call.SetVideoEnabled(false)
	case CameraStop:
		err = l.call.StopVideo()
	case CameraOn:
		if !upgrade {
			return // the call's own offer or accept already says our video is on
		}
		if err = l.call.SetVideoEnabled(true); err == nil {
			l.log.Info().Msg("turned our video on")
		}
	default:
		return
	}
	if err != nil {
		l.log.Error().Err(err).Stringer("camera", c).Msg("announcing our camera failed")
	} else if c != CameraOn {
		l.log.Info().Stringer("camera", c).Msg("announced our camera off")
	}
}

// stanzaQueue runs the Leg's video stanzas (AcceptVideo, SetVideoEnabled, StopVideo) in
// order, until the call is done (D18): meowcaller sends them synchronously, and the
// callbacks that ask for them must not block or race each other. add never blocks. A
// goroutine runs only while stanzas are queued, so a Leg whose call never reports its
// end (an unanswered call the bridge left, whose terminate never comes) keeps none.
type stanzaQueue struct {
	done <-chan struct{} // the call's end: nothing left to announce

	mu      sync.Mutex
	todo    []func()
	running bool // a drain goroutine owns todo's head
}

func (q *stanzaQueue) add(f func()) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.todo = append(q.todo, f)
	if !q.running {
		q.running = true
		go q.drain()
	}
}

// drain sends the queued stanzas one after the other and ends when none is left; one
// drain runs at a time, so the order holds.
func (q *stanzaQueue) drain() {
	for {
		q.mu.Lock()
		select {
		case <-q.done:
			q.todo = nil
		default:
		}
		if len(q.todo) == 0 {
			q.running = false
			q.mu.Unlock()
			return
		}
		f := q.todo[0]
		q.todo = q.todo[1:]
		q.mu.Unlock()
		f()
	}
}

// busy reports whether a drain goroutine runs (tests).
func (q *stanzaQueue) busy() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.running
}
