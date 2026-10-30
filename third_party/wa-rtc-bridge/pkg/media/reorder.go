package media

import (
	"sync"
	"time"
)

// RTPPacket is the part of an RTP packet the receive path needs. Payload is owned by
// the packet: the Reorder holds on to it.
type RTPPacket struct {
	Seq     uint16
	TS      uint32
	Payload []byte
}

// Ordered is a packet released in sequence order. Lost is the number of sequence
// numbers skipped right before it, so the decoder knows to conceal a gap.
type Ordered struct {
	RTPPacket
	Lost int
}

// ReorderStats are a Reorder's counters since the previous Take.
type ReorderStats struct {
	Late    int           // dropped: arrived after its slot was declared lost
	Dup     int           // dropped: already delivered or already held
	Resyncs int           // sequence jumps too large to be loss or reordering
	MaxHold time.Duration // longest a packet waited behind a hole
}

const (
	reorderWindow = 64 // slots, i.e. 1.28 s of 20 ms packets
	// maxLossRun is the longest forward sequence jump still taken as loss (a minute of
	// 20 ms packets, media-sdk's discontinuity threshold); a longer one is a restarted
	// sequence and resyncs without counting loss.
	maxLossRun = 3000
	// staleResync is how many consecutive packets far behind the window it takes to
	// accept them as a restarted sequence; one stray old packet must not resync.
	staleResync = 3
)

type reorderSlot struct {
	p         RTPPacket
	at        time.Time // when it arrived, for held packets
	held      bool
	delivered bool // p.Seq was released; tells Dup from Late
}

// Reorder puts RTP packets back in sequence order with a bounded wait, replacing
// media-sdk/jitter (m2-verify media §3), which double-delivers duplicates and reports
// loss only cumulatively. In-order packets pass straight through; a packet behind a
// hole waits until it has been held for latency, then the hole is declared lost.
// It is deterministic (the caller passes now and calls Expire by Deadline), so it
// needs no goroutine or timer. Push, Expire and Deadline belong to the track reader;
// Take may run on another goroutine.
type Reorder struct {
	mu      sync.Mutex
	latency time.Duration
	slots   [reorderWindow]reorderSlot // indexed by seq % reorderWindow
	next    uint16                     // the next seq to release
	started bool
	held    int
	stale   int // consecutive packets far behind next
	out     []Ordered
	acc     ReorderStats
}

// NewReorder returns a Reorder that waits at most latency for a missing packet.
func NewReorder(latency time.Duration) *Reorder { return &Reorder{latency: latency} }

// Push adds a packet that arrived at now and returns the packets that are now in
// order. The returned slice is reused by the next Push or Expire.
func (r *Reorder) Push(p RTPPacket, now time.Time) []Ordered {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.out = r.out[:0]
	if !r.started {
		r.started = true
		r.next = p.Seq
	}
	d := int16(p.Seq - r.next)
	switch {
	case d < 0 && d > -reorderWindow:
		r.stale = 0
		if s := &r.slots[p.Seq%reorderWindow]; s.delivered && s.p.Seq == p.Seq {
			r.acc.Dup++
		} else {
			r.acc.Late++
		}
	case d < 0:
		if r.stale++; r.stale < staleResync {
			r.acc.Late++
			break
		}
		r.resync(p, now)
	case d >= maxLossRun:
		r.resync(p, now)
	case d >= reorderWindow:
		// A loss burst longer than the window: everything before p is given up on.
		r.restart(p, now, true)
	default:
		r.stale = 0
		s := &r.slots[p.Seq%reorderWindow]
		if s.held {
			r.acc.Dup++
			break
		}
		*s = reorderSlot{p: p, at: now, held: true}
		r.held++
		r.drain(now)
	}
	return r.out
}

// Expire releases every packet that has waited at least latency behind a hole, with
// the packets before it in sequence order and the holes counted as lost.
func (r *Reorder) Expire(now time.Time) []Ordered {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.out = r.out[:0]
	for r.held > 0 {
		// The farthest expired packet decides how far to release; anything held
		// before it goes out with it, as order has to be kept.
		last := -1
		for d := 1; d < reorderWindow; d++ {
			if s := &r.slots[(r.next+uint16(d))%reorderWindow]; s.held && now.Sub(s.at) >= r.latency {
				last = d
			}
		}
		if last < 0 {
			break
		}
		r.release(r.next+uint16(last), now)
		r.drain(now)
	}
	return r.out
}

// Deadline returns when the oldest held packet expires, so the reader can bound its
// blocking read; false when nothing is held.
func (r *Reorder) Deadline() (time.Time, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var dl time.Time
	if r.held == 0 {
		return dl, false
	}
	for i := range r.slots {
		if s := &r.slots[i]; s.held && (dl.IsZero() || s.at.Before(dl)) {
			dl = s.at
		}
	}
	return dl.Add(r.latency), true
}

// Take returns the counters since the previous Take and resets them.
func (r *Reorder) Take() ReorderStats {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.acc
	r.acc = ReorderStats{}
	return s
}

// Add folds b into a, e.g. to sum intervals.
func (a *ReorderStats) Add(b ReorderStats) {
	a.Late += b.Late
	a.Dup += b.Dup
	a.Resyncs += b.Resyncs
	a.MaxHold = max(a.MaxHold, b.MaxHold)
}

// drain releases the held packets that are next in sequence.
func (r *Reorder) drain(now time.Time) {
	for {
		s := &r.slots[r.next%reorderWindow]
		if !s.held || s.p.Seq != r.next {
			return
		}
		r.emit(s, 0, now)
	}
}

// release emits every held packet up to and including seq, declaring the holes
// between them lost.
func (r *Reorder) release(seq uint16, now time.Time) {
	lost := 0
	for r.next != seq+1 {
		s := &r.slots[r.next%reorderWindow]
		if !s.held {
			lost++
			s.delivered = false
			r.next++
			continue
		}
		r.emit(s, lost, now)
		lost = 0
	}
}

// emit releases the held packet in s (which is r.next) and advances r.next.
func (r *Reorder) emit(s *reorderSlot, lost int, now time.Time) {
	r.acc.MaxHold = max(r.acc.MaxHold, now.Sub(s.at))
	r.out = append(r.out, Ordered{RTPPacket: s.p, Lost: lost})
	s.p.Payload = nil // the receiver owns it now; only the seq is kept for Dup
	s.held, s.delivered = false, true
	r.held--
	r.next++
}

// resync flushes what is held, in order, and restarts the sequence at p.
func (r *Reorder) resync(p RTPPacket, now time.Time) {
	r.acc.Resyncs++
	r.restart(p, now, false)
}

// restart flushes what is held, in order, and releases p as the new next packet. With
// loss set, the sequence numbers between the flushed packets and p count as lost.
func (r *Reorder) restart(p RTPPacket, now time.Time, loss bool) {
	r.stale = 0
	if r.held > 0 {
		for d := reorderWindow - 1; d > 0; d-- {
			if r.slots[(r.next+uint16(d))%reorderWindow].held {
				r.release(r.next+uint16(d), now)
				break
			}
		}
	}
	lost := 0
	if loss {
		lost = int(p.Seq - r.next)
	}
	r.slots = [reorderWindow]reorderSlot{}
	r.next = p.Seq
	s := &r.slots[p.Seq%reorderWindow]
	*s = reorderSlot{p: p, at: now, held: true}
	r.held = 1
	r.emit(s, lost, now)
}
