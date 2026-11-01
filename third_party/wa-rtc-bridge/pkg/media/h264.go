package media

import "bytes"

// H.264 in Annex-B form, as WhatsApp sends it and LiveKit takes it (m6-plan §4.2): just
// enough of a parser to tell key frames, cut a stream into access units and keep the
// parameter sets in front of an IDR. One NAL scan for all of it; no meowcaller import, so
// pkg/media stays free of the WhatsApp library (V2a).

// NAL unit types (H.264 table 7-1) that the helpers below look at.
const (
	nalSlice = 1 // a non-IDR slice
	nalIDR   = 5
	nalSEI   = 6
	nalSPS   = 7
	nalPPS   = 8
	nalAUD   = 9 // access unit delimiter
)

// VideoClockRate is H.264's RTP clock (RFC 6184): VideoFrame.RTPTime counts in it.
const VideoClockRate = 90000

var startCode = []byte{0, 0, 1}

// nalUnits returns the NAL units of an Annex-B stream, without their start codes and
// trailing zero bytes (the leading 0 of a 4-byte start code is one; a NAL unit never ends
// in 0). Bytes before the first start code are not a NAL unit.
func nalUnits(data []byte) [][]byte {
	var nals [][]byte
	add := func(n []byte) {
		if n = bytes.TrimRight(n, "\x00"); len(n) > 0 {
			nals = append(nals, n)
		}
	}
	start := -1
	for i := 0; ; {
		j := bytes.Index(data[i:], startCode)
		if j < 0 {
			break
		}
		if start >= 0 {
			add(data[start : i+j])
		}
		i += j + len(startCode)
		start = i
	}
	if start >= 0 {
		add(data[start:])
	}
	return nals
}

// nalType is the type in a NAL unit's header byte.
func nalType(n []byte) byte { return n[0] & 0x1f }

// NALTypes returns the NAL unit types of an Annex-B access unit, in order.
func NALTypes(au []byte) []byte {
	var types []byte
	for _, n := range nalUnits(au) {
		types = append(types, nalType(n))
	}
	return types
}

// KeyFrame reports whether an Annex-B access unit contains an IDR slice: a decoder can
// start there (given the SPS and PPS, see ParameterSets).
func KeyFrame(au []byte) bool { return bytes.IndexByte(NALTypes(au), nalIDR) >= 0 }

// HasParameterSets reports whether an Annex-B access unit carries both an SPS and a PPS.
func HasParameterSets(au []byte) bool { return hasParameterSets(NALTypes(au)) }

func hasParameterSets(types []byte) bool {
	return bytes.IndexByte(types, nalSPS) >= 0 && bytes.IndexByte(types, nalPPS) >= 0
}

// SplitAccessUnits cuts a raw Annex-B H.264 stream (an encoder's output, ffmpeg -f h264)
// into access units, each with 4-byte start codes. A new one starts at an AUD, SEI, SPS or
// PPS, or at a slice whose first_mb_in_slice is 0, once the current one holds a slice
// (H.264 7.4.1.2.3, enough for encoder output with whole frames).
func SplitAccessUnits(data []byte) [][]byte {
	var aus [][]byte
	var cur []byte
	hasSlice := false
	for _, n := range nalUnits(data) {
		typ := nalType(n)
		slice := typ == nalSlice || typ == nalIDR
		begins := typ == nalSEI || typ == nalSPS || typ == nalPPS || typ == nalAUD ||
			(slice && len(n) > 1 && n[1]&0x80 != 0) // first_mb_in_slice ue(v) == 0 is a single 1 bit
		if begins && hasSlice {
			aus = append(aus, cur)
			cur, hasSlice = nil, false
		}
		cur = appendNAL(cur, n)
		hasSlice = hasSlice || slice
	}
	if hasSlice {
		aus = append(aus, cur)
	}
	return aus
}

// appendNAL appends n to an Annex-B buffer with a 4-byte start code.
func appendNAL(dst, n []byte) []byte {
	dst = append(dst, 0, 0, 0, 1)
	return append(dst, n...)
}

// ParameterSets keeps a stream's last SPS and PPS and puts them in front of an IDR
// access unit that comes without them. A receiver that starts at such an IDR (LiveKit's
// SFU locks a subscriber's stream only on a packet with an SPS; pion sends cached
// parameter sets only once) can decode it then. WhatsApp's periodic IDRs carry both;
// whether the ones it sends for a keyframe request do is not known yet. The zero value is
// ready; it is not safe for concurrent use (one per stream, owned by its writer).
type ParameterSets struct {
	sps, pps []byte // the last ones seen, NAL units without start codes; never aliased
}

// Repair records the SPS and PPS that au carries and returns au, or, if au is a key frame
// that lacks either, a new access unit with the last SPS and PPS seen inserted before its
// first slice (inserted true). Without both seen so far au is returned as it is. au is
// never written.
func (p *ParameterSets) Repair(au []byte) (out []byte, inserted bool) {
	nals := nalUnits(au)
	types := make([]byte, len(nals))
	for i, n := range nals {
		switch types[i] = nalType(n); types[i] {
		case nalSPS:
			p.sps = bytes.Clone(n)
		case nalPPS:
			p.pps = bytes.Clone(n)
		}
	}
	if bytes.IndexByte(types, nalIDR) < 0 || hasParameterSets(types) || p.sps == nil || p.pps == nil {
		return au, false
	}
	// The ones au has were just recorded, so inserting both never puts an older SPS or
	// PPS after a newer one; at worst au then holds an identical copy.
	out = make([]byte, 0, len(au)+len(p.sps)+len(p.pps)+8)
	for _, n := range nals {
		if typ := nalType(n); !inserted && (typ == nalSlice || typ == nalIDR) {
			out = appendNAL(appendNAL(out, p.sps), p.pps)
			inserted = true
		}
		out = appendNAL(out, n)
	}
	return out, inserted
}
