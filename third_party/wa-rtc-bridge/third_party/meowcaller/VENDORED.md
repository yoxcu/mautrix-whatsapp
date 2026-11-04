# Vendored meowcaller

- Upstream: https://github.com/purpshell/meowcaller at `c48c3e2a243c672c942cbf0c941d14161720d540` (MIT, see LICENSE).
- Vendored from the source clone at `e32bd4570c44a5fd07faf3958df65bd1102de2af`, upstream plus our commits on its `wa-rtc-bridge` branch:
  - `b614031` Video: RTP timestamp on participant frames, RequestPeerKeyframe
  - `2394f30` Video: a state stanza without device_orientation reports -1
  - `e32bd45` Call.EndLocally: end a call on this device without a stanza
- Changes: imports `github.com/polymorfa/hypermeow` → `go.mau.fi/whatsmeow` (v0.0.0-20261026125351-1fbae988179a);
  examples, audio/malgo, docs, datasheets and diag browser tooling dropped.
- Regenerate with `scripts/vendor-meowcaller.sh`; do not edit by hand. Fixes (PRs #26/#43/#49)
  go into the source clone as commits first.
