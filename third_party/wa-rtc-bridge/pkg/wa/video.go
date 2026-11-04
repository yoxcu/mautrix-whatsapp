package wa

import (
	"sync"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/purpshell/meowcaller/signaling"

	"wa-rtc-bridge/pkg/media"
)

// The Leg's video (m6-plan §4.4): it receives the peer's H.264 access units and passes
// them on to SendVideoTo's sink with the peer's camera state, and it is the only sender
// of our camera's stanzas (D18), which follow VideoIn's source (send.go, m7-plan D30).

// RefuseVideo is the bridge's, before Answer or right after Dial: the call takes no
// video, so the Leg sends state 0 at a video call's media start and after each switch to
// video it accepts, after which the phone turns the call to voice (docs/m6.md block 1a),
// and our camera is never sent. A call that turned into a group call gets no 0 (m8-plan
// D59).
func (l *Leg) RefuseVideo() {
	l.smu.Lock()
	l.snd.refuse()
	l.smu.Unlock()
}

// SendVideoTo makes sink the destination of the peer's video from the next frame on;
// nil = drop (bridge.VideoSource). After a 1:1 call turned into a group call it only
// drops (m8-plan D59).
func (l *Leg) SendVideoTo(sink media.VideoSink) {
	l.vout.Lock()
	defer l.vout.Unlock()
	if !l.grouped {
		l.video.Set(sink)
	}
}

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

// VideoStats returns the video counters since the previous call, received and sent; of
// rx the times, the last values, VideoCall and Upgrades are kept (media.VideoRxStats.Kept).
// One taker per Leg.
func (l *Leg) VideoStats() (rx media.VideoRxStats, tx media.VideoTxStats) {
	l.vmu.Lock()
	rx = l.vrx
	l.vrx = rx.Kept()
	l.vmu.Unlock()
	l.smu.Lock()
	tx = l.snd.take()
	l.smu.Unlock()
	return rx, tx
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
	l.vout.Lock() // the sink sees no frame after escalated's camera off
	l.video.WriteVideo(media.VideoFrame{AU: f.AccessUnit, RTPTime: f.RTPTimestamp, At: now, Orientation: o})
	l.vout.Unlock()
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
// <video> state stanza of the peer: it counts, passes the camera state on, queues the
// acceptance of a switch to video and hands the state to our camera's sender (D30's 4
// and 0 rows). It sends nothing itself.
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
		l.vout.Lock()
		l.video.SetVideoActive(on)
		l.vout.Unlock()
	}
	if s.Upgrade {
		l.stanzas.add(func() { l.acceptUpgrade(l.clk.Now()) })
	}
	now := l.clk.Now()
	l.sendEvent(func(sn *sender) step { return sn.peerState(now, s.Raw) })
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
// goroutine); then our camera follows its source (D30). A call that turned into a group
// call takes none (m8-plan D59): a member's switch is not accepted.
func (l *Leg) acceptUpgrade(now time.Time) {
	l.vout.Lock()
	grouped := l.grouped
	l.vout.Unlock()
	if grouped {
		l.log.Info().Msg("not accepting a switch to video: the call is a group call")
		return
	}
	if err := l.call.AcceptVideo(); err != nil {
		l.log.Error().Err(err).Msg("accepting the peer's switch to video failed")
		return
	}
	l.vmu.Lock()
	l.vrx.Upgrades++
	l.vmu.Unlock()
	l.markVideoOn(now)
	l.log.Info().Msg("accepted the peer's switch to video")
	l.sendEvent(func(s *sender) step { return s.accepted(now) })
}

// markVideoOn marks the peer's video as able to start at now (the verdict's start), once.
func (l *Leg) markVideoOn(now time.Time) {
	l.vmu.Lock()
	if l.vrx.VideoOn.IsZero() {
		l.vrx.VideoOn = now
	}
	l.vmu.Unlock()
}

// queue runs the Leg's work in order until the call is done: our video stanzas
// (AcceptVideo, SetVideoEnabled, StopVideo; D18), which meowcaller sends synchronously
// while the callbacks that ask for them must not block or race each other, and our
// frames (SendVideoWithDuration), which the source's goroutine must not wait for. add
// never blocks. A goroutine runs only while work is queued, so a Leg whose call never
// reports its end (an unanswered call the bridge left, whose terminate never comes)
// keeps none.
type queue struct {
	done <-chan struct{} // the call's end: nothing left to send

	mu      sync.Mutex
	todo    []func()
	running bool // a drain goroutine owns todo's head
}

func (q *queue) add(f func()) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.todo = append(q.todo, f)
	if !q.running {
		q.running = true
		go q.drain()
	}
}

// len is how much work waits, not counting the one running.
func (q *queue) len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.todo)
}

// drain runs the queued work one after the other and ends when none is left; one drain
// runs at a time, so the order holds.
func (q *queue) drain() {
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
func (q *queue) busy() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.running
}
