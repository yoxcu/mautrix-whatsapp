package media

import (
	"fmt"
	"math"
	"sync"
)

// Ring is the bounded FIFO between a pushing and a pulling clock (design §2). It is
// both a Sink and a Source, accepts writes and reads of any length, so it also does
// all re-chunking (e.g. meowcaller's 60 ms frames to our 20 ms ones).
//
// Policy:
//   - Reads return false until Prefill samples are buffered.
//   - A read that finds fewer samples than requested is an underrun: it returns false,
//     keeps what is buffered and waits for Prefill again.
//   - A write that would exceed Max drops the oldest samples down to Prefill, so latency
//     snaps back to its target in one step instead of creeping at Max.
//
// Safe for one writer and one reader goroutine (and Take from a third).
type Ring struct {
	mu      sync.Mutex
	buf     []float32 // len == max
	head    int       // index of the oldest sample
	n       int       // buffered samples
	prefill int
	primed  bool
	acc     RingStats // counters since the last Take
}

// RingStats are a Ring's counters since the previous Take; Fill is the current level.
type RingStats struct {
	In, Out   int     // samples written / read
	Writes    int     // WritePCM calls (packets, for a ring fed by a network leg)
	Underruns int     // reads that found too little
	Overflows int     // writes that dropped old samples
	Dropped   int     // samples dropped by overflows
	Peak      float32 // largest |sample| written
	Fill      int     // samples buffered now
}

// Add is s and t together: two rings' counters (Peak is the larger one).
func (s RingStats) Add(t RingStats) RingStats {
	return RingStats{In: s.In + t.In, Out: s.Out + t.Out, Writes: s.Writes + t.Writes,
		Underruns: s.Underruns + t.Underruns, Overflows: s.Overflows + t.Overflows, Dropped: s.Dropped + t.Dropped,
		Peak: max(s.Peak, t.Peak), Fill: s.Fill + t.Fill}
}

// NewRing returns a ring that holds at most max samples and starts reading once prefill
// samples are buffered. It panics if max <= prefill.
func NewRing(prefill, max int) *Ring {
	if prefill < 0 || max <= prefill {
		panic(fmt.Sprintf("media: NewRing(prefill=%d, max=%d): need 0 <= prefill < max", prefill, max))
	}
	return &Ring{buf: make([]float32, max), prefill: prefill}
}

// WritePCM implements Sink.
func (r *Ring) WritePCM(src []float32) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.acc.In += len(src)
	r.acc.Writes++
	for _, s := range src {
		if a := float32(math.Abs(float64(s))); a > r.acc.Peak {
			r.acc.Peak = a
		}
	}
	if over := r.n + len(src) - len(r.buf); over > 0 {
		drop := r.n + len(src) - r.prefill
		r.acc.Overflows++
		r.acc.Dropped += drop
		if drop > r.n {
			src = src[drop-r.n:]
			drop = r.n
		}
		r.head = (r.head + drop) % len(r.buf)
		r.n -= drop
	}
	tail := (r.head + r.n) % len(r.buf)
	c := copy(r.buf[tail:], src)
	copy(r.buf, src[c:])
	r.n += len(src)
}

// ReadPCM implements Source.
func (r *Ring) ReadPCM(dst []float32) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.primed {
		if r.n < r.prefill || r.n < len(dst) {
			return false
		}
		r.primed = true
	}
	if r.n < len(dst) {
		r.acc.Underruns++
		r.primed = false
		return false
	}
	c := copy(dst, r.buf[r.head:min(r.head+len(dst), len(r.buf))])
	copy(dst[c:], r.buf)
	r.head = (r.head + len(dst)) % len(r.buf)
	r.n -= len(dst)
	r.acc.Out += len(dst)
	return true
}

// Take returns the counters since the previous Take and resets them.
func (r *Ring) Take() RingStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.acc
	s.Fill = r.n
	r.acc = RingStats{}
	return s
}
