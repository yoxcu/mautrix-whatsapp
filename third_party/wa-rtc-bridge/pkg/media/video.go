package media

import (
	"encoding/binary"
	"sync"
	"time"
)

// Video is encoded H.264 passed through, not decoded (M6a): a leg that receives video
// pushes access units into a VideoSink, the next to Sink for audio. Unlike audio there
// is no pull side and no clock: frames go on as they arrive.

// VideoFrame is one H.264 access unit as a leg received it: Annex-B with start codes,
// whole. After a loss meowcaller withholds frames until an IDR; the first frames of a
// stream may still precede the first IDR, so a sink decodes from a key frame on
// (KeyFrame).
type VideoFrame struct {
	AU      []byte    // owned by the receiver; never written after WriteVideo
	RTPTime uint32    // the sender's 90 kHz RTP timestamp
	At      time.Time // arrival
	// Orientation is the clockwise quarter turns (0-3) that show the frame upright, -1
	// unknown: the leg's best value (pkg/wa decides it).
	Orientation int
}

// VP8Frame is one VP8 frame of a Matrix camera, whole, as pkg/lk assembles it from RTP:
// the hop from pkg/lk to the VP8 stage (pkg/transcode), which transcodes it to the
// VideoFrames WhatsApp gets (m7-plan D36).
type VP8Frame struct {
	Data    []byte    // owned by the receiver
	RTPTime uint32    // the sender's 90 kHz RTP timestamp
	At      time.Time // arrival
	Key     bool      // a VP8 key frame
	// W, H are a key frame's size, parsed once by pkg/lk, which hands no key frame under
	// 16×16 (the SFU's 8×8 blanks before an unpublish carry no picture); else 0.
	W, H int
}

// IVF is the file format VP8 frames take to ffmpeg's ivf demuxer: a file header, then
// each frame after its size and pts. The VP8 stage feeds ffmpeg with it, lk-test records
// a camera in it and scripts/ivfpar writes the stage's test clips: one writer for all.

// IVFFrameCount is the offset of the header's frame count (uint32, little endian).
const IVFFrameCount = 24

// IVFHeader is the file header for VP8 frames of w×h in the time base 1/timeBase, with
// the frame count 0: a stream has no end yet (a file may set it at IVFFrameCount).
func IVFHeader(w, h, timeBase int) []byte {
	hdr := make([]byte, 32)
	copy(hdr, "DKIF")
	binary.LittleEndian.PutUint16(hdr[6:], 32)
	copy(hdr[8:], "VP80")
	binary.LittleEndian.PutUint16(hdr[12:], uint16(w))
	binary.LittleEndian.PutUint16(hdr[14:], uint16(h))
	binary.LittleEndian.PutUint32(hdr[16:], uint32(timeBase))
	binary.LittleEndian.PutUint32(hdr[20:], 1)
	return hdr
}

// AppendIVF appends one IVF frame, data at pts, to dst.
func AppendIVF(dst []byte, pts uint64, data []byte) []byte {
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(data)))
	return append(binary.LittleEndian.AppendUint64(dst, pts), data...)
}

// VideoSink is pushed encoded video. Its methods never block.
type VideoSink interface {
	WriteVideo(f VideoFrame)
	// SetVideoActive passes on the far side's camera state from signalling: false = it
	// went off, true = it is on again. Frames decide when a picture shows.
	SetVideoActive(on bool)
}

// VideoSwitch is a VideoSink that forwards to whichever VideoSink was set last; with
// none it drops. The video analogue of Switch: a producer wired once (a leg) follows a
// consumer that comes later (the LiveKit track). Seal ends it for good. The zero value
// is ready to use; safe from any goroutine.
type VideoSwitch struct {
	mu     sync.Mutex // held across the call, so a replaced sink is never written again
	dst    VideoSink
	sealed bool // Seal: it drops from now on, and Set changes nothing
}

// Set makes dst the sink from the next call on; nil = drop. Once Set returns, the
// previous sink is not called any more. After Seal it does nothing.
func (s *VideoSwitch) Set(dst VideoSink) {
	s.mu.Lock()
	if !s.sealed {
		s.dst = dst
	}
	s.mu.Unlock()
}

// Seal tells the current sink, if any, that the far side's camera is off, then drops
// every call from now on, also a later Set's sink (a leg whose call takes no video any
// more, m8-plan D59). Once Seal returns, no frame reaches a sink; it is idempotent.
func (s *VideoSwitch) Seal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dst != nil {
		s.dst.SetVideoActive(false)
	}
	s.dst, s.sealed = nil, true
}

// WriteVideo implements VideoSink.
func (s *VideoSwitch) WriteVideo(f VideoFrame) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dst != nil {
		s.dst.WriteVideo(f)
	}
}

// SetVideoActive implements VideoSink.
func (s *VideoSwitch) SetVideoActive(on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dst != nil {
		s.dst.SetVideoActive(on)
	}
}

// VideoRxStats are a video source's counters since the previous take; the times, the
// last values, VideoCall and Upgrades are kept across takes (Kept).
type VideoRxStats struct {
	Frames, Bytes, KeyFrames int
	MaxGap                   time.Duration // longest pause between two frames, ending in this interval
	First, FirstKey, Last    time.Time     // the call's first frame, first key frame and latest frame
	// VideoOn is when the peer's video could start: the media start of a video call,
	// or the first accepted switch to video. The verdict's start check counts from it.
	VideoOn           time.Time
	VideoCall         bool // a video call from its offer; else VideoOn, if set, is the first accepted switch
	Upgrades          int  // accepted switches to video
	Orientation       int  // the last frame's VideoFrame.Orientation (the leg's best value), -1 no frame yet
	RTPOrientation    int  // the last per-packet value, -1 none seen (raw, for the verdict)
	StanzaOrientation int  // the last stanza's device_orientation, -1 none seen (raw)
	States            int  // <video> state stanzas from the peer
	LastRaw           int  // the last stanza's raw state, -1 none yet
	CameraOff         bool // a camera-off stanza (raw 0 or 6) came in this interval
	KeyframeRequests  int  // RequestKeyframe calls passed on to the far side
}

// VideoTxStats are a video target's counters for what it sends to its far side, since
// the previous take (m7-plan §5). Every frame written to it is taken, failed, dropped
// for one reason, or still queued.
type VideoTxStats struct {
	Frames int // written to the target
	Taken  int // handed to the far side's sender and taken: what it packetizes
	Errors int // handed and refused (the call's media had ended)
	// Dropped by the target itself, so that a handed frame is a packetized one (D30).
	DroppedBeforeAnswer int // before the answer
	DroppedOff          int // while the source says our camera is off
	DroppedGated        int // while our camera-on announcement is on its way
	DroppedVoice        int // in a voice call
	DroppedWaitIDR      int // while the far side waits for an IDR
	DroppedQueue        int // the queue was full
	IDRs                int // of Taken
	KeyframeRequests    int // the far side's, passed on to the source
	OwnRequests         int // the target's own, to the source: after a turn-on, while it waits for an IDR
	// MaxKeyframeWait is the longest time from the first request of a wait to the IDR
	// that ended it.
	MaxKeyframeWait     time.Duration
	CameraOn, CameraOff int // our camera announced on, off
}

// Add sums b into s; MaxKeyframeWait is the longer of the two.
func (s *VideoTxStats) Add(b VideoTxStats) {
	s.Frames += b.Frames
	s.Taken += b.Taken
	s.Errors += b.Errors
	s.DroppedBeforeAnswer += b.DroppedBeforeAnswer
	s.DroppedOff += b.DroppedOff
	s.DroppedGated += b.DroppedGated
	s.DroppedVoice += b.DroppedVoice
	s.DroppedWaitIDR += b.DroppedWaitIDR
	s.DroppedQueue += b.DroppedQueue
	s.IDRs += b.IDRs
	s.KeyframeRequests += b.KeyframeRequests
	s.OwnRequests += b.OwnRequests
	s.MaxKeyframeWait = max(s.MaxKeyframeWait, b.MaxKeyframeWait)
	s.CameraOn += b.CameraOn
	s.CameraOff += b.CameraOff
}

// Kept is what a source's next take starts from: the fields kept across takes, with
// every counter zero.
func (s VideoRxStats) Kept() VideoRxStats {
	return VideoRxStats{First: s.First, FirstKey: s.FirstKey, Last: s.Last, VideoOn: s.VideoOn, VideoCall: s.VideoCall,
		Upgrades: s.Upgrades, Orientation: s.Orientation, RTPOrientation: s.RTPOrientation,
		StanzaOrientation: s.StanzaOrientation, LastRaw: s.LastRaw}
}
