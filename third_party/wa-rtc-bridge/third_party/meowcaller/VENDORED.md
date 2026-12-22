# Vendored meowcaller

- Upstream: https://github.com/purpshell/meowcaller at `c48c3e2a243c672c942cbf0c941d14161720d540` (MIT, see LICENSE).
- Vendored from the source clone at `771a8b295c633f51638377ccbba2e897e07fda9b`, upstream plus our commits on its `wa-rtc-bridge-m8` branch:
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
  - `771a8b2` onReject: a 1:1 call whose roster names only the peer ends at the peer's decline
- Changes: imports `github.com/polymorfa/hypermeow` → `go.mau.fi/whatsmeow` (v0.0.0-20261026125351-1fbae988179a);
  examples, audio/malgo, docs, datasheets and diag browser tooling dropped.
- Regenerate with `scripts/vendor-meowcaller.sh`; do not edit by hand. Fixes (PRs #26/#43/#49)
  go into the source clone as commits first.
