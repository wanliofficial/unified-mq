#!/usr/bin/env bash
# Regenerate frame.json from the REAL third-party github.com/comger/sl651 codec
# and diff it against the committed copy.
#
# The SL651 codec lives in the upstream repo's `internal/sl651` package, which
# Go forbids importing from outside the module. So (like `go get`, but pinned)
# we fetch the exact upstream commit into a local, git-ignored `.upstream/`
# checkout and copy our driver (driver/main.go) to <checkout>/zz_evidence/ --
# inside the module, so it can import the real, UNMODIFIED codec. No upstream
# source is vendored or committed; we clone at run time.
#
# First run needs network to fetch the pinned commit; after that .upstream/ is
# reused offline (the codec is stdlib-only, so no module downloads are needed).
#
#   usage: ./run.sh
#   exit 0 = PASS (deterministic fields match), non-zero = FAIL (drift)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"
PIN="a20a6ae8bd2eb417662461e070caddef4abb133b"
# Upstream checkout lives OUTSIDE the repo tree: rebar3 ct copies test/ into
# _build/test/extras/ and chokes on a nested .git with read-only object files.
CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/unified-mq/s13-sl651-go"
UP="$CACHE/upstream"

if ! command -v go >/dev/null 2>&1; then
  echo "SKIP: go not installed; cannot regenerate third-party frame" >&2
  exit 2
fi

if [ ! -d "$UP/.git" ] || [ "$(git -C "$UP" rev-parse HEAD 2>/dev/null || true)" != "$PIN" ]; then
  echo ">>> fetching comger/sl651 @ $PIN into $UP (needs network, once)" >&2
  rm -rf "$UP"
  mkdir -p "$CACHE"
  git init -q "$UP"
  git -C "$UP" remote add origin https://github.com/comger/sl651.git
  git -C "$UP" fetch -q --depth 1 origin "$PIN"
  git -C "$UP" checkout -q "$PIN"
fi

# Copy the driver INSIDE the module so it can import internal/sl651.
rm -rf "$UP/zz_evidence"
mkdir -p "$UP/zz_evidence"
cp "$HERE/driver/main.go" "$UP/zz_evidence/main.go"

tmp="$(mktemp)"
trap 'rm -f "$tmp"; rm -rf "$UP/zz_evidence"' EXIT

( cd "$UP" && GOTOOLCHAIN=local go run ./zz_evidence ) >"$tmp" 2>/tmp/sl651_ev.err
cat /tmp/sl651_ev.err    # sample_hex line is informational only

if diff -q "$tmp" frame.json >/dev/null; then
  echo "PASS: comger/sl651 reproduces frame.json (deterministic fields)"
else
  echo "FAIL: frame.json drifted from the third-party codec:" >&2
  diff -u frame.json "$tmp" >&2 || true
  exit 1
fi