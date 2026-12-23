package bridge

import (
	"cmp"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"wa-rtc-bridge/pkg/media"
)

// tileCam is a tile's camera track: which frames it got, by their RTP time, and the camera
// states.
type tileCam struct {
	mu     sync.Mutex
	frames []uint32
	states []bool
}

func (c *tileCam) WriteVideo(f media.VideoFrame) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.frames = append(c.frames, f.RTPTime)
}

func (c *tileCam) SetVideoActive(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.states = append(c.states, on)
}

func (c *tileCam) take() []uint32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	f := c.frames
	c.frames = nil
	return f
}

// film is a frame of p's camera, numbered n.
func (p *crowdPerson) film(n uint32) {
	p.cam.WriteVideo(media.VideoFrame{RTPTime: n, At: time.Now()})
}

// A person's camera is on their tile alone, with its states, and the tile's key frame
// requests reach that person alone (m8b-plan 4.2). When they leave it ends.
func TestTileCamera(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, _ *logBuf) {
		a, b := c.person("A"), c.person("B")
		c.enter(a, b)
		a.film(1)
		b.film(2)
		a.film(3)
		a.cam.SetVideoActive(false)
		A, B := c.call("A"), c.call("B")
		if x, y := A.cam.take(), B.cam.take(); !slices.Equal(x, []uint32{1, 3}) || !slices.Equal(y, []uint32{2}) {
			t.Errorf("A's tile shows %v, B's %v", x, y)
		}
		if len(A.cam.states) != 1 || A.cam.states[0] || len(B.cam.states) != 0 {
			t.Errorf("A's tile was told %v, B's %v; want A's alone, off", A.cam.states, B.cam.states)
		}
		B.ask()
		if a.asked.Load() != 0 || b.asked.Load() != 1 {
			t.Errorf("A was asked %d times, B %d", a.asked.Load(), b.asked.Load())
		}
		if s := bot.Stats().Tiles; s.Cameras != 2 || s.Waited != 0 {
			t.Errorf("stats %+v", s)
		}
		c.leave(a)
		time.Sleep(tileGrace + time.Second)
		synctest.Wait()
		a.film(4)
		if got := A.cam.take(); len(got) != 0 {
			t.Errorf("a tile that closed got %v", got)
		}
		c.enter(a) // with a new tile
		a.film(5)
		if got := c.call("A").cam.take(); !slices.Equal(got, []uint32{5}) {
			t.Errorf("the new tile shows %v", got)
		}
	})
}

// Six cameras are shown, in the order they came; the next one waits and moves up when one
// of them has been off for 5 s or its person left. Whoever was off that long and comes back
// stands at the end.
func TestTileCameraPlaces(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, logs *logBuf) {
		var all []*crowdPerson
		for _, name := range []string{"A", "B", "C", "D", "E", "F", "G", "H"} {
			all = append(all, c.person(name))
		}
		c.enter(all...)
		time.Sleep(time.Second)
		synctest.Wait()
		// film lets these people's cameras send for d and returns whose is shown at its end.
		film := func(d time.Duration, names string) string {
			for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(200 * time.Millisecond) {
				for _, p := range all {
					c.call(p.name).cam.take()
				}
				for _, name := range names {
					all[name-'A'].film(1)
				}
			}
			shown := ""
			for _, p := range all {
				if len(c.call(p.name).cam.take()) > 0 {
					shown += p.name
				}
			}
			return shown
		}
		check := func(what, got, want string) {
			t.Helper()
			if got != want {
				t.Errorf("%s: %s shown, want %s", what, got, want)
			}
		}
		check("H first, then all but G", film(time.Second, "HABCDEF"), "ABCDEH")
		check("all eight", film(10*time.Second, "GABCDEFH"), "ABCDEH")
		if s := bot.Stats().Tiles; s.Cameras != 6 || s.Waited != 2 {
			t.Errorf("stats %+v, want 6 cameras and 2 that waited", s)
		}
		check("C off for less than 5 s", film(4500*time.Millisecond, "ABDEFGH"), "ABDEH")
		check("C on again", film(time.Second, "ABCDEFGH"), "ABCDEH")
		check("C off", film(6*time.Second, "ABDEFGH"), "ABDEFH")
		check("C back", film(time.Second, "ABCDEFGH"), "ABDEFH")
		c.leave(all[0])
		check("A leaves with the camera on", film(tileGrace+2*time.Second, "ABCDEFGH"), "BDEFGH")
		if s := bot.Stats().Tiles; s.Cameras != 6 || s.Waited != 1 {
			t.Errorf("stats %+v, want 6 cameras and C that waited again", s)
		}
		time.Sleep(media.CameraIdle)
		bot.Stats()
		if s := bot.Stats().Tiles; s.Cameras != 0 {
			t.Errorf("all cameras off: stats %+v", s)
		}
		if n := len(logs.lines("a person's camera waits for a place")); n != 3 {
			t.Errorf("%d lines of a camera that waits, want 3", n)
		}
		if n := len(logs.lines("a person's camera is on their tile")); n != 8 { // six, F, G
			t.Errorf("%d lines of a camera that is shown, want 8", n)
		}
	})
}

// What a showing was like is logged when it ends, per person: the frame rate while the camera
// sent, and how long a key frame request waited for its answer (docs/m8.md block 10).
func TestTileCameraLine(t *testing.T) {
	crowdTest(t, func(t *testing.T, c *crowd, bot *matrixCall, logs *logBuf) {
		a, b := c.person("A"), c.person("B")
		c.enter(a, b)
		key := []byte{0, 0, 0, 1, 0x65, 0}
		// Ten seconds at 10 fps: a request after 2 s, answered 300 ms later, and one repeated
		// after 5 s that is answered 700 ms after the first.
		c.call("A").ask() // not shown yet: not counted
		for n := range 101 {
			f := media.VideoFrame{RTPTime: uint32(n), At: time.Now()}
			if n == 0 || n == 23 || n == 57 {
				f.AU = key
			}
			a.cam.WriteVideo(f)
			if n == 20 || n == 50 || n == 53 {
				c.call("A").ask()
			}
			time.Sleep(100 * time.Millisecond)
		}
		// B's request is never answered.
		b.film(1)
		c.call("B").ask()
		time.Sleep(4 * time.Second)
		b.film(2)
		c.leave(b)
		time.Sleep(tileGrace + time.Second)
		synctest.Wait()
		bot.Stats()
		got := logs.lines("a person's camera is off their tile")
		if len(got) != 2 {
			t.Fatalf("%d lines, want A's and B's: %v", len(got), got)
		}
		slices.SortFunc(got, func(x, y map[string]any) int { return cmp.Compare(x["person"].(float64), y["person"].(float64)) })
		for i, want := range []map[string]any{
			{"shown_s": 10.0, "frames": 101.0, "fps": 10.0, "key_frames": 3.0, "key_requests": 3.0, "key_wait_max_ms": 700.0},
			{"shown_s": 4.0, "frames": 2.0, "key_frames": 0.0, "key_requests": 1.0, "key_wait_max_ms": 4000.0},
		} {
			for k, v := range want {
				if got[i][k] != v {
					t.Errorf("line %d: %s = %v, want %v", i, k, got[i][k], v)
				}
			}
		}
	})
}

// Tiles joined with VideoNone show no camera and count none.
func TestTileCameraVideoNone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCrowd()
		bot, _, _ := newTestCall(t, nil, nil)
		bot.person, bot.personVideo = c.join, VideoNone
		bot.ShowPeople(c)
		defer bot.Hangup("over")
		a := c.person("A")
		c.enter(a)
		a.film(1)
		if l := c.call("A"); l.video != VideoNone || len(l.cam.take()) != 0 || bot.Stats().Tiles.Cameras != 0 {
			t.Error("a tile without video shows a camera")
		}
	})
}
