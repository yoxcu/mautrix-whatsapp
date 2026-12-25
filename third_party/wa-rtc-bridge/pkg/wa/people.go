package wa

import (
	"errors"
	"sync"
	"time"

	"github.com/purpshell/meowcaller"
	"github.com/rs/zerolog"
	"go.mau.fi/whatsmeow/types"

	"wa-rtc-bridge/pkg/bridge"
	"wa-rtc-bridge/pkg/media"
)

// The people of a call from a group portal (m8b-plan sections 3 and 4.2), one voice and one camera each. A group
// call's come from meowcaller's OnParticipantAudio, one ring per device; the 1:1 call to a
// group's one other member (m8-plan D51) has one person, whose voice is the whole call's
// audio: meowcaller may name the answering device by phone number, and someone the member
// adds is in its mix (D59). A DM portal's call has no people.

// seqRestart is how far a sequence number must jump back to be a restarted sender rather
// than a late packet (RFC 3550's MAX_MISORDER).
const seqRestart = 100

// LatePacket reports whether an audio packet numbered seq comes late or repeated after
// one numbered last of the same device; OnParticipantAudio delivers those too.
func LatePacket(last, seq uint16) bool {
	step := int16(seq - last)
	return step > -seqRestart && step <= 0
}

// people is a Leg's bridge.People. Its lock is taken before a mixer's and never by a
// reader, so the pullers of the voices do not wait for it.
type people struct {
	lid     func(types.JID) types.JID // Session.LID: a phone-number account's LID, empty if unknown
	rx      RingConfig                // of each device's ring
	log     zerolog.Logger
	request func(ssrc uint32) error // of each person's camera
	out     *media.Mixer            // the Leg's AudioOut: every voice not taken
	changed chan struct{}

	mu       sync.Mutex
	list     []*person             // everyone a roster or a packet named, in that order
	accounts map[types.JID]*person // by each JID, without its device, that named them
	decided  bool                  // a roster named a connected device: rosters alone say who is connected
	over     bool                  // the call ended: nobody is connected any more
	gone     media.RingStats       // of the rings dropped since the last stats
	heard    int                   // people heard at least once
	late     int                   // late or repeated packets, dropped
}

// person is one account, a bridge.Person. The people's lock guards it, but for the camera,
// which has its own.
type person struct {
	*camera
	p         *people
	id        string
	self      bool // our own account on another device: not a person of the call, and not heard
	connected bool
	heard     bool
	voice     *media.Mixer // of their devices
	devices   map[types.JID]*voiceDevice
	leave     func() // takes voice out of AudioOut; nil while taken

	filming types.JID // the device whose frames the camera shows
	filmed  time.Time // its last frame
}

// voiceDevice is one device's audio.
type voiceDevice struct {
	ring   *media.Ring
	remove func() // out of the person's voice
	seq    uint16 // the last packet's
}

var (
	_ bridge.PeopleSource = (*Leg)(nil)
	_ bridge.People       = (*people)(nil)
	_ bridge.Person       = (*person)(nil)
)

// errNoFrame: whoever sent no frame yet has no stream to ask for a key frame.
var errNoFrame = errors.New("no frame of this person's camera yet")

func newPeople(lid func(types.JID) types.JID, rx RingConfig, request func(ssrc uint32) error,
	log zerolog.Logger) *people {
	return &people{lid: lid, rx: rx, request: request, log: log, out: media.NewMixer(), changed: make(chan struct{}, 1),
		accounts: map[types.JID]*person{}}
}

// Connected are the people in the call now. In a group call they are the members with a
// connected device in the roster, once one named any; before that, whoever was heard. The
// one member of a 1:1 call is connected from the accept to the end.
func (p *people) Connected() []bridge.Person {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []bridge.Person
	for _, who := range p.list {
		if who.connected {
			out = append(out, who)
		}
	}
	return out
}

func (p *people) Changed() <-chan struct{} { return p.changed }

func (who *person) ID() string { return who.id }

func (who *person) Take() media.Source {
	who.p.mu.Lock()
	defer who.p.mu.Unlock()
	if who.leave != nil {
		who.leave()
		who.leave = nil
	}
	return who.voice
}

func (who *person) Return() {
	who.p.mu.Lock()
	defer who.p.mu.Unlock()
	if who.leave == nil {
		who.leave = who.p.out.Add(who.voice)
	}
}

// account is the person jids name (a member's JID and, if a roster gives it, their
// number), new if none of them is known; p.mu must be held. A number's LID is looked up
// only while the number is new, so the packets read the store at most once per account.
func (p *people) account(jids ...types.JID) *person {
	var names []types.JID
	for _, j := range jids {
		if !j.IsEmpty() {
			names = append(names, j.ToNonAD())
		}
	}
	var who *person
	for _, j := range names {
		if who = p.accounts[j]; who != nil {
			break
		}
	}
	if who == nil && len(names) > 0 {
		if lid := p.lid(names[0]); !lid.IsEmpty() && lid != names[0] {
			names = append([]types.JID{lid}, names...)
			who = p.accounts[lid]
		}
	}
	if who == nil {
		who = &person{p: p, camera: newCamera(p.request, p.log), voice: media.NewMixer(), devices: map[types.JID]*voiceDevice{}}
		if len(names) > 0 {
			who.id = names[0].String() // the LID, if one is known
		}
		who.leave = p.out.Add(who.voice)
		p.list = append(p.list, who)
	}
	for _, j := range names {
		p.accounts[j] = who
	}
	return who
}

// packet is meowcaller's OnParticipantAudio of a group call, on its relay goroutine: f
// into its device's ring. A voice is heard also while the roster does not have the
// person, only our own account's never.
func (p *people) packet(f meowcaller.ParticipantAudioFrame) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.over {
		return
	}
	who := p.account(f.Sender)
	if who.self {
		return
	}
	d := who.devices[f.Device]
	if d == nil {
		d = &voiceDevice{ring: p.rx.new()}
		d.remove = who.voice.Add(d.ring)
		who.devices[f.Device] = d
	} else if LatePacket(d.seq, f.SequenceNumber) {
		p.late++
		return
	}
	d.seq = f.SequenceNumber
	d.ring.WritePCM(f.PCM)
	if !who.heard {
		who.heard = true
		p.heard++
		p.log.Info().Int("people", p.heard).Msg("first audio from a group member")
	}
	if !p.decided {
		p.connect(who, true)
	}
}

// video is meowcaller's OnParticipantVideoFrame of a group call, on its relay goroutine: f
// to its sender's camera. A camera is one device's at a time: another's frames are dropped
// until it has been off, by when bridge's cameras have ended the first's showing: the
// other's starts at a key frame. No
// stanza says a camera's state or orientation here (videoState): its frames do.
func (p *people) video(now time.Time, f meowcaller.ParticipantVideoFrame) {
	if who := p.films(now, f); who != nil {
		who.camera.frame(now, f)
	}
}

// films is who f shows, nil if it goes nowhere.
func (p *people) films(now time.Time, f meowcaller.ParticipantVideoFrame) *person {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.over {
		return nil
	}
	who := p.account(f.Sender)
	if who.self || f.Device != who.filming && now.Sub(who.filmed) <= media.CameraIdle {
		return nil
	}
	who.filming, who.filmed = f.Device, now
	return who
}

// addVideo adds the counters of everyone's camera since the previous call to rx.
func (p *people) addVideo(rx *media.VideoRxStats) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, who := range p.list {
		rx.Add(who.camera.take())
	}
}

// update takes a group call's roster.
func (p *people) update(st meowcaller.GroupCallState) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.over {
		return
	}
	in := map[*person]bool{}
	for _, m := range st.Participants {
		who := p.account(m.JID, m.PN)
		who.self = who.self || m.Self
		if !who.self && connectedDevices(m, nil) > 0 {
			in[who] = true
		}
	}
	p.decided = p.decided || len(in) > 0
	if !p.decided {
		return
	}
	for _, who := range p.list {
		p.connect(who, in[who])
	}
}

// accepted connects the one person of a 1:1 call: the member answered.
func (p *people) accepted() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.over {
		p.connect(p.list[0], true)
	}
}

// end is the end of the call: everyone has left.
func (p *people) end() {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.over {
		return
	}
	p.over = true
	for _, who := range p.list {
		p.connect(who, false)
	}
	if p.heard > 0 {
		p.log.Info().Int("people", p.heard).Int("late_packets", p.late).Msg("whatsapp group call audio")
	}
}

// connect records whether who is connected; p.mu must be held. Whoever left leaves no
// audio behind, and their devices start anew if they come back.
func (p *people) connect(who *person, on bool) {
	if who.connected == on {
		return
	}
	who.connected = on
	if !on {
		for _, d := range who.devices {
			d.remove()
			p.gone = p.gone.Add(d.ring.Take())
		}
		p.gone.Fill = 0
		clear(who.devices)
	}
	select {
	case p.changed <- struct{}{}:
	default:
	}
}

// stats sums the rings' counters since the previous call: everyone's, also of voices
// taken and of people who left, so the watchdog sees every packet played.
func (p *people) stats() media.RingStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.gone
	p.gone = media.RingStats{}
	for _, who := range p.list {
		for _, d := range who.devices {
			s = s.Add(d.ring.Take())
		}
	}
	return s
}

// People are the call's people (bridge.PeopleSource); nil for a DM portal's call.
func (l *Leg) People() bridge.People {
	if l.people == nil {
		return nil
	}
	return l.people
}

// setMember makes l the 1:1 call to a group's one other member (m8-plan D51), before
// meowcaller's callbacks are registered: member is its one person.
func (l *Leg) setMember(member types.JID, lid func(types.JID) types.JID) {
	l.setPeople(lid)
	who := l.people.account(member)
	who.voice.Add(l.rx)
	who.camera = l.cam // the call's one camera, with the phone's states
}

// setPeople gives l people.
func (l *Leg) setPeople(lid func(types.JID) types.JID) {
	l.people = newPeople(lid, l.ring, func(ssrc uint32) error {
		if ssrc == 0 {
			return errNoFrame
		}
		return l.call.RequestParticipantKeyframe(ssrc)
	}, l.log)
}
