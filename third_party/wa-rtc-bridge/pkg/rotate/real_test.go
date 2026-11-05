package rotate

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"wa-rtc-bridge/pkg/media"
)

// The tests with the real ffmpeg (m6-plan §14.8): skipped without ffmpeg, its libx264
// or its transpose filter (the standalone image's build stage has none of them).

// realFFmpeg skips the test unless ffmpeg can run ffmpegArgs.
func realFFmpeg(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("no ffmpeg")
	}
	for what, args := range map[string][]string{" libx264 ": {"-encoders"}, " transpose ": {"-filters"}} {
		out, err := exec.Command("ffmpeg", append([]string{"-hide_banner"}, args...)...).Output()
		if err != nil || !bytes.Contains(out, []byte(what)) {
			t.Skipf("ffmpeg without%s", what)
		}
	}
}

// timedSink records each frame with its arrival.
type timedSink struct {
	sink
	at []time.Time
}

func (k *timedSink) WriteVideo(f media.VideoFrame) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.frames = append(k.frames, f)
	k.at = append(k.at, time.Now())
}

// rotateClip runs aus through a stage with the real ffmpeg, with orientation o, every
// 15 ms (faster than WhatsApp's 67 ms, slower than one frame through ffmpeg), and
// returns what came out, its latencies (WriteVideo → the sink) and the stage's stats.
func rotateClip(t *testing.T, aus [][]byte, o int) ([]media.VideoFrame, []time.Duration, Stats) {
	t.Helper()
	out := &timedSink{}
	var logs logBuf
	s := New(out, nil, zerolog.New(&logs))
	defer s.Close()
	sent := map[uint32]time.Time{}
	for i, au := range aus {
		rtp := uint32(6000 * (i + 1))
		sent[rtp] = time.Now()
		s.WriteVideo(media.VideoFrame{AU: au, RTPTime: rtp, At: time.Now(), Orientation: o})
		time.Sleep(15 * time.Millisecond)
	}
	waitFor(t, "every frame out of ffmpeg", func() bool { return len(out.got()) == len(aus) })
	st := s.Take()
	if st.Failed || st.Dropped != 0 {
		t.Fatalf("stats %+v; logs:\n%s", st, logs.String())
	}
	out.mu.Lock()
	defer out.mu.Unlock()
	var lat []time.Duration
	for i, f := range out.frames {
		if want := uint32(6000 * (i + 1)); f.RTPTime != want || f.Orientation != 0 {
			t.Fatalf("output %d: RTP time %d orientation %d, want %d and 0", i, f.RTPTime, f.Orientation, want)
		}
		lat = append(lat, out.at[i].Sub(sent[f.RTPTime]))
	}
	return slices.Clone(out.frames), lat, st
}

func mainClip(t *testing.T) [][]byte {
	t.Helper()
	data, err := os.ReadFile("../media/testdata/wa-main-320x212.h264")
	if err != nil {
		t.Fatal(err)
	}
	aus := media.SplitAccessUnits(data)
	if len(aus) != 120 {
		t.Fatalf("the Main clip has %d access units", len(aus))
	}
	return aus
}

// concat writes access units as one raw H.264 file.
func concat(t *testing.T, frames []media.VideoFrame, name string) string {
	t.Helper()
	var raw []byte
	for _, f := range frames {
		raw = append(raw, f.AU...)
	}
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// The Main clip turned clockwise: 120 in, 120 out with the input's times, Constrained
// Baseline 212x320 that decodes without an error, an IDR with SPS+PPS at the input's
// IDRs (0, 60) and at least every 15 frames, ≤ 20 ms per frame (median).
func TestRealMainClip(t *testing.T) {
	realFFmpeg(t)
	frames, lat, st := rotateClip(t, mainClip(t), 1)
	if st.Starts != 1 || st.Frames != 120 {
		t.Errorf("stats %+v", st)
	}
	var keys []int
	for i, f := range frames {
		if media.KeyFrame(f.AU) {
			keys = append(keys, i)
			if !media.HasParameterSets(f.AU) {
				t.Errorf("output IDR %d without SPS+PPS: %v", i, media.NALTypes(f.AU))
			}
		}
	}
	if !slices.Contains(keys, 0) || !slices.Contains(keys, 60) {
		t.Errorf("output IDRs at %v, want 0 and 60 among them", keys)
	}
	for i := 1; i < len(keys); i++ {
		if keys[i]-keys[i-1] > gop {
			t.Errorf("output IDRs at %v: more than %d frames apart", keys, gop)
			break
		}
	}
	if last := keys[len(keys)-1]; len(frames)-last > gop {
		t.Errorf("output IDRs at %v", keys)
	}
	path := concat(t, frames, "rotated.h264")
	out, err := exec.Command("ffprobe", "-v", "error", "-select_streams", "v", "-show_entries",
		"stream=profile,width,height", "-of", "json", path).Output()
	if err != nil {
		t.Fatal(err)
	}
	var probe struct {
		Streams []struct {
			Profile       string
			Width, Height int
		}
	}
	if err := json.Unmarshal(out, &probe); err != nil || len(probe.Streams) != 1 {
		t.Fatalf("ffprobe: %s (%v)", out, err)
	}
	if p := probe.Streams[0]; p.Profile != "Constrained Baseline" || p.Width != 212 || p.Height != 320 {
		t.Errorf("ffprobe: %+v, want Constrained Baseline 212x320", p)
	}
	if n, errs := decode(t, path); errs != "" || n != 120 {
		t.Errorf("decoded %d frames; errors: %s", n, errs)
	}
	slices.Sort(lat)
	t.Logf("IDRs at %v; latency median %v, max %v", keys, lat[len(lat)/2].Round(100*time.Microsecond),
		lat[len(lat)-1].Round(100*time.Microsecond))
	if med := lat[len(lat)/2]; med > 20*time.Millisecond {
		t.Errorf("median latency %v, want ≤ 20 ms", med)
	}
}

// decode decodes a raw H.264 file, stopping at the first error, and returns the frame
// count and ffmpeg's errors ("" for a clean decode).
func decode(t *testing.T, path string) (int, string) {
	t.Helper()
	cmd := exec.Command("ffmpeg", "-nostdin", "-v", "error", "-xerror", "-f", "h264", "-i", path,
		"-fps_mode", "passthrough", "-f", "framemd5", "-")
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	n := 0
	for _, l := range strings.Split(stdout.String(), "\n") {
		if l != "" && !strings.HasPrefix(l, "#") {
			n++
		}
	}
	errs := strings.TrimSpace(stderr.String())
	if err != nil && errs == "" {
		errs = err.Error()
	}
	return n, errs
}

// makeClip encodes frames of lavfi source src as a WhatsApp-shaped Main stream (one
// IDR at the start, SPS+PPS in front, no B frames) and returns its access units.
func makeClip(t *testing.T, src, vf string, frames int) [][]byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "clip.h264")
	args := []string{"-nostdin", "-v", "error", "-f", "lavfi", "-i", src}
	if vf != "" {
		args = append(args, "-vf", vf)
	}
	args = append(args, "-frames:v", strconv.Itoa(frames), "-c:v", "libx264", "-profile:v", "main", "-pix_fmt",
		"yuv420p", "-bf", "0", "-g", "60", "-x264-params", "repeat-headers=1", "-f", "h264", path)
	if out, err := exec.Command("ffmpeg", args...).CombinedOutput(); err != nil {
		t.Fatalf("ffmpeg: %v: %s", err, out)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	aus := media.SplitAccessUnits(data)
	if len(aus) != frames || !media.KeyFrame(aus[0]) {
		t.Fatalf("clip of %s: %d access units", src, len(aus))
	}
	return aus
}

// The direction of each turn, by a marker: a 64x32 picture whose top-left 16x16 block is
// white comes out with the block in the corner a clockwise turn of o quarters puts it
// in, at the turned size.
func TestRealDirections(t *testing.T) {
	realFFmpeg(t)
	clip := makeClip(t, "color=c=black:s=64x32:r=15", "drawbox=x=0:y=0:w=16:h=16:color=white:t=fill", 5)
	for _, tc := range []struct {
		o      int
		w, h   int
		corner string
	}{{1, 32, 64, "top-right"}, {2, 64, 32, "bottom-right"}, {3, 32, 64, "bottom-left"}} {
		frames, _, _ := rotateClip(t, clip, tc.o)
		w, h, ok := media.VideoSize(frames[0].AU)
		if !ok || w != tc.w || h != tc.h {
			t.Errorf("orientation %d (%s): %dx%d, want %dx%d", tc.o, filters[tc.o], w, h, tc.w, tc.h)
			continue
		}
		gray, err := exec.Command("ffmpeg", "-nostdin", "-v", "error", "-f", "h264", "-i",
			concat(t, frames[:1], "first.h264"), "-frames:v", "1", "-f", "rawvideo", "-pix_fmt", "gray", "-").Output()
		if err != nil || len(gray) != w*h {
			t.Fatalf("decoding: %d bytes, %v", len(gray), err)
		}
		at := func(x, y int) byte { return gray[y*w+x] } // the middle of each corner's 16x16 block
		corners := map[string]byte{"top-left": at(8, 8), "top-right": at(w-8, 8), "bottom-left": at(8, h-8),
			"bottom-right": at(w-8, h-8)}
		for name, v := range corners {
			if white := v > 128; white != (name == tc.corner) {
				t.Errorf("orientation %d (%s): %s is %d, want the white block in the %s", tc.o, filters[tc.o], name, v,
					tc.corner)
			}
		}
	}
}

// A size change while rotating: 30 frames at 320x212, then 30 at 480x320, turned
// clockwise: the output changes from 212x320 to 320x480 at the second clip's first IDR,
// in a second process.
func TestRealResize(t *testing.T) {
	realFFmpeg(t)
	clip := append(mainClip(t)[:30:30], makeClip(t, "testsrc2=size=480x320:rate=15", "", 30)...)
	frames, _, st := rotateClip(t, clip, 1)
	if st.Starts != 2 {
		t.Errorf("stats %+v, want 2 starts", st)
	}
	for i, f := range frames {
		if !media.KeyFrame(f.AU) {
			continue
		}
		w, h, _ := media.VideoSize(f.AU)
		want := [2]int{212, 320}
		if i >= 30 {
			want = [2]int{320, 480}
		}
		if [2]int{w, h} != want {
			t.Errorf("output IDR %d: %dx%d, want %dx%d", i, w, h, want[0], want[1])
		}
	}
	if !media.KeyFrame(frames[30].AU) {
		t.Errorf("output 30 (the second clip's IDR) is no key frame: %v", media.NALTypes(frames[30].AU))
	}
}
