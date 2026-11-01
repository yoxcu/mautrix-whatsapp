# Vendored meowcaller

- Upstream: https://github.com/purpshell/meowcaller at `c48c3e2a243c672c942cbf0c941d14161720d540` (MIT, see LICENSE).
- Vendored from the source clone at `b614031c96083f45c3047d10f4b96587f168c60a`, upstream plus our commits on its `wa-rtc-bridge` branch:
  - `b614031` Video: RTP timestamp on participant frames, RequestPeerKeyframe
- Changes: imports `github.com/polymorfa/hypermeow` → `go.mau.fi/whatsmeow` (v0.0.0-20261026125351-1fbae988179a);
  examples, audio/malgo, docs, datasheets and diag browser tooling dropped.
- Regenerate with `scripts/vendor-meowcaller.sh`; do not edit by hand. Fixes (PRs #26/#43/#49)
  go into the source clone as commits first.
