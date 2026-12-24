# Vendored meowcaller

- Upstream: https://github.com/purpshell/meowcaller at `c48c3e2a243c672c942cbf0c941d14161720d540` (MIT, see LICENSE).
- Vendored from the source clone at `cf87841c3ef1207ca53c875ad34f371ec4334c26`, upstream plus our commits on its `wa-rtc-bridge-cameras` branch:
  - `b614031` Video: RTP timestamp on participant frames, RequestPeerKeyframe
  - `2394f30` Video: a state stanza without device_orientation reports -1
  - `43ca298` M8 S1a: an unanswered incoming group call starts no media and no rekey
  - `5e77f7d` M8 S1b: one member's reject does not end a group call
  - `a0afe5c` M8 S1c: WithJIDFormatter names every JID in log lines and errors
  - `40cb61c` M8 S1d: GroupCallTargets names members by LID; the group bound is exported
  - `1331f12` M8 S1 review: rtp and srtp get no logger for a peer once a formatter is set (CF1, DF1, DF3)
  - `b338118` M8 S1 review: a rekey request that arrives before Answer is fanned out at Answer (CF2)
  - `7274112` M8 S1 review: a reject still ends an incoming group call that rings unanswered (CF3)
  - `bc30c99` M8 S1 review: the group call bound is exported as two constants (DF2)
  - `92c73d8` M8 S2-S3 review: a group roster marks our own entry (Self)
  - `2302c64` M8 final review: only the upper group bound is exported (design-F8)
  - `e32bd45` Call.EndLocally: end a call on this device without a stanza
  - `ee95faf` Call.EndLocally: refuse once our accept went out; report whether it ended
  - `af3a9f0` Merge branch 'wa-rtc-bridge' into wa-rtc-bridge-m8
  - `9202f2b` M8b T1: Call.OnParticipantAudio: each decoded packet with its sender
  - `789e641` M8b T1: log the sender fields of a group call's mute_v2 and video stanzas
  - `a883131` M8b T1: the new test's imports in the order that is gofmt's once vendored
  - `fbda134` M8b T1b: keep what a repeated or older group_update brings
  - `f1c19cc` M8b T1b: a newer partial group_update keeps the PIDs and the relay
  - `0c691e4` M8b T1b: take RTP payload type 122 as audio
  - `771a8b2` onReject: a 1:1 call whose roster names only the peer ends at the peer's decline
  - `74b9bc1` Merge branch 'wa-rtc-bridge-m8' into wa-rtc-bridge-tiles
  - `f3d5167` M8b T1c: an abandoned relay connect leaves nothing behind
  - `eb73615` M8b T1c: a group call's media follows its relay
  - `330c086` M8b T1c: tell the relay who joined, also without a new allocation
  - `abf1395` M8b T8: no member of a group call turns our camera on
  - `ef7937b` M8b T9: a key frame request for one participant of a group call
  - `d95ab3a` M8b T9: read the audio a group's video packets carry
  - `d48c67c` M8b T9: carried audio is read by the call's rule, not the PID
  - `ed2c524` Call.SetMediaPaused: stop and resume all media we send
  - `cf87841` Merge branch 'wa-rtc-bridge-tiles' into wa-rtc-bridge-cameras: Call.SetMediaPaused
- Changes: imports `github.com/polymorfa/hypermeow` → `go.mau.fi/whatsmeow` (v0.0.0-20261026125351-1fbae988179a);
  examples, audio/malgo, docs, datasheets and diag browser tooling dropped.
- Regenerate with `scripts/vendor-meowcaller.sh`; do not edit by hand. Fixes (PRs #26/#43/#49)
  go into the source clone as commits first.
