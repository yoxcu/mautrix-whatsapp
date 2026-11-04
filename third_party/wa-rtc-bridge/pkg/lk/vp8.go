package lk

import (
	"bytes"
	"encoding/binary"
	"sync"
	"time"

	"github.com/pion/rtp/codecs"
	"github.com/rs/zerolog"

	"wa-rtc-bridge/pkg/media"
)

const (
	// minCameraSize: a key frame smaller on either side is one of the SFU's blank
	// frames (six 8×8 key frames before an unsubscribe's EOF, m7-plan [lk] §3), never a
	// camera's picture.
	minCameraSize = 16
	// pliRetry is how long a PLI waits for its key frame before it is sent again: the
	// SFU passes one per layer on to the publisher at most every second (500 ms for LOW,
	// SFU receiver_base.go:60-66), so a faster retry would be dropped there (D25). It is
	// no floor of ours: after a key frame the next request asks at once.
	pliRetry = time.Second
	// pictureIDs is the modulus of the VP8 PictureIDs the SFU forwards: its munger
	// numbers a downtrack's frames without a gap, across its own drops and layer
	// switches, in 15 bits (livekit pkg/sfu/codecmunger/vp8.go:139, :264, :278).
	pictureIDs = 1 << 15
)

// assembler turns one camera reader's ordered VP8 RTP into whole frames (m7-plan D36):
// a frame starts at a partition head (S=1, PID=0), takes the packets of its timestamp
// and ends at the marker, with no hole. A new head drops a frame still open (the
// cut-off frame at a layer switch), empty payloads count for the sequence only
// (padding), and after any dropped frame it drops until a key frame. A hole between
// frames may have held only padding, which the SFU never retransmits (its bandwidth
// probes, livekit pkg/sfu/downtrack.go:1355-1362): the next head's PictureID tells
// whether a frame was in it, as it does after a Reorder resync, which reports no hole.
// Without PictureIDs every hole is a lost frame. It asks for the key frame with a PLI
// on its own track, the one PLI path (D25), and so does CameraKeyframe. It runs on the
// reader's goroutine; only take runs elsewhere.
type assembler struct {
	cam       *remoteCamera
	pli       func() error // a PLI for this reader's track
	now       func() time.Time
	repairing func() bool // the Reorder waits for a hole's repair, which a PLI would cancel
	log       zerolog.Logger
	since     time.Time // the subscribe, for the first key frame's delay

	open, key bool // a frame is being assembled, and it is a key frame
	ts        uint32
	pid       int // the last frame head's PictureID; -1 before the first, or without one
	buf       []byte
	needKey   bool      // frames are dropped until a key frame
	lastPLI   time.Time // our PLI no key frame has answered yet
	w, h      int       // the last key frame's size; 0 before the first
	loggedErr bool

	mu sync.Mutex // st, shared with Take
	st CameraStats
}

func newAssembler(cam *remoteCamera, since time.Time, pli func() error, log zerolog.Logger) *assembler {
	return &assembler{cam: cam, since: since, pli: pli, log: log, needKey: true, pid: -1}
}

// Write implements stream.
func (a *assembler) Write(o media.Ordered) {
	now := a.now()
	if o.Lost > 0 {
		a.count(func(st *CameraStats) { st.Lost++ })
		if a.open || a.pid < 0 {
			a.broken()
		} // else the next head's PictureID tells whether a frame was lost
	}
	if len(o.Payload) == 0 {
		return // padding
	}
	var vp codecs.VP8Packet
	data, err := vp.Unmarshal(o.Payload)
	switch {
	case err != nil || len(data) == 0:
		a.broken()
	case vp.S == 1 && vp.PID == 0:
		if a.open {
			a.drop() // its marker never came
		}
		a.follow(&vp)
		a.open, a.ts, a.key, a.buf = true, o.TS, data[0]&1 == 0, append(a.buf[:0], data...)
	case a.open && o.TS == a.ts:
		a.buf = append(a.buf, data...)
	default:
		a.broken() // a frame without its head
	}
	if !a.open || !a.key {
		a.ask(now) // the packets of a key frame being assembled answer every request
	}
	if a.open && o.Marker {
		a.complete(now)
	}
}

// follow waits for a key frame if the frame head vp does not continue the PictureIDs.
func (a *assembler) follow(vp *codecs.VP8Packet) {
	pid := -1
	if vp.I == 1 {
		pid = int(vp.PictureID)
	}
	if a.pid >= 0 && pid != (a.pid+1)%pictureIDs {
		a.needKey = true // a frame was lost
	}
	a.pid = pid
}

// broken drops the open frame, if any, and waits for a key frame.
func (a *assembler) broken() {
	if a.open {
		a.drop()
	}
	a.needKey = true
}

func (a *assembler) drop() {
	a.open, a.needKey = false, true
	a.count(func(st *CameraStats) { st.Dropped++ })
}

// complete hands the frame on, unless it waits for a key frame or is too small.
func (a *assembler) complete(now time.Time) {
	a.open = false
	f := media.VP8Frame{RTPTime: a.ts, At: now, Key: a.key}
	if a.key {
		w, h, ok := vp8KeyFrame(a.buf)
		switch {
		case !ok:
			a.drop()
			return
		case w < minCameraSize || h < minCameraSize:
			a.count(func(st *CameraStats) { st.Dropped++ })
			return
		}
		if a.w == 0 {
			a.log.Info().Int("width", w).Int("height", h).Int64("after_ms", now.Sub(a.since).Milliseconds()).
				Msg("remote camera: first key frame")
		} else if w != a.w || h != a.h {
			a.count(func(st *CameraStats) { st.SizeChanges++ })
		}
		a.w, a.h, f.W, f.H = w, h, w, h
		a.needKey, a.lastPLI = false, time.Time{}
		a.cam.wantKey.Store(false)
	} else if a.needKey {
		a.count(func(st *CameraStats) { st.Dropped++ })
		return
	}
	f.Data = bytes.Clone(a.buf)
	if !a.cam.deliver(f) {
		// Paused: the frames after the resume may refer to this one, which the stage never
		// got (in flight at the pause, or the SFU ignored it: it does while congestion
		// pauses the downtrack, livekit pkg/sfu/forwarder.go:625-632), so it is a gap.
		a.drop()
		return
	}
	a.count(func(st *CameraStats) {
		st.Frames++
		if f.Key {
			st.KeyFrames++
			st.W, st.H = f.W, f.H
		}
	})
}

// ask sends a PLI while a key frame is wanted (by the assembler or CameraKeyframe),
// again after pliRetry while none came, and never while the Reorder waits for a hole,
// because a PLI makes the SFU stop retransmitting until the next key frame ([lk] §5),
// nor while the camera is paused: its resume asks.
func (a *assembler) ask(now time.Time) {
	if !a.needKey && !a.cam.wantKey.Load() || !a.lastPLI.IsZero() && now.Sub(a.lastPLI) < pliRetry || a.repairing() ||
		a.cam.paused() {
		return
	}
	a.lastPLI = now
	err := a.pli()
	a.count(func(st *CameraStats) { st.PLIs++ })
	if err != nil && !a.loggedErr {
		a.loggedErr = true
		a.log.Warn().Err(err).Msg("sending a PLI for the remote camera failed")
	}
}

func (a *assembler) count(f func(st *CameraStats)) {
	a.mu.Lock()
	defer a.mu.Unlock()
	f(&a.st)
}

func (a *assembler) take() CameraStats {
	a.mu.Lock()
	defer a.mu.Unlock()
	st := a.st
	a.st = CameraStats{}
	return st
}

// vp8KeyFrame reports whether data, one VP8 frame, is a key frame, and its size: the
// frame tag's inverse key bit clear, the start code 9d 01 2a, then the 14-bit width
// and height (RFC 6386 §9.1). The VP8 twin of media.KeyFrame, parsed once (D36).
func vp8KeyFrame(data []byte) (w, h int, ok bool) {
	if len(data) < 10 || data[0]&1 != 0 || data[3] != 0x9d || data[4] != 0x01 || data[5] != 0x2a {
		return 0, 0, false
	}
	return int(binary.LittleEndian.Uint16(data[6:]) & 0x3fff), int(binary.LittleEndian.Uint16(data[8:]) & 0x3fff), true
}
