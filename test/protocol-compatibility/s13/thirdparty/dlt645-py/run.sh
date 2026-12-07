#!/usr/bin/env bash
# Regenerate frame.json from the REAL third-party PyPI library `dlt645`
# v3.2.0 and diff it against the committed copy. This proves the bytes pinned
# in s13_e2e_conformance_SUITE (dlt645_thirdparty_py) are genuinely what the
# third-party library emits / decodes.
#
# First run needs network to `pip install` the library (Apache-2.0) into a
# local, git-ignored .vendor/ directory; after that it is fully offline.
# Mirrors the Go harnesses (go get once, then offline from the module cache).
#
#   usage: ./run.sh
#   exit 0 = PASS (byte-identical), non-zero = FAIL (drift)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"
VENDOR="$HERE/.vendor"

if ! command -v python3 >/dev/null 2>&1; then
  echo "SKIP: python3 not installed; cannot regenerate third-party frame" >&2
  exit 2
fi

# Install the pinned, real library once (offline afterwards). --target keeps
# it local so nothing touches the system site-packages.
if ! PYTHONPATH="$VENDOR" python3 -c "import dlt645" >/dev/null 2>&1; then
  echo ">>> installing dlt645==3.2.0 into local .vendor (needs network, once)" >&2
  python3 -m pip install --quiet --target "$VENDOR" "dlt645==3.2.0" >&2
fi

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT

PYTHONPATH="$VENDOR" python3 main.py >"$tmp"

if diff -q "$tmp" frame.json >/dev/null; then
  echo "PASS: dlt645 v3.2.0 reproduces frame.json byte-for-byte"
else
  echo "FAIL: frame.json drifted from what the third-party library emits:" >&2
  diff -u frame.json "$tmp" >&2 || true
  exit 1
fi