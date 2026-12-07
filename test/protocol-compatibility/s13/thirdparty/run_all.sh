#!/usr/bin/env bash
# Reproducibility audit for every S13 third-party interop harness.
#
# Each subdirectory with a run.sh pins a real, public third-party library and
# regenerates (or decodes) a committed artifact, diffing it byte-for-byte. This
# script runs them all and prints a PASS/FAIL/SKIP tally, so "the committed
# evidence is reproducible" is one command rather than a claim.
#
#   usage: ./run_all.sh [harness ...]     # default: every subdir with run.sh
#   exit  0 = all PASS/SKIP, 1 = any FAIL
#
# Prerequisites (per harness, see each README):
#   - Go >= 1.21 for the Go harnesses; jt1078-assettrack additionally needs
#     Go >= 1.27 (its library's go.mod floor) and will auto-find a cached
#     toolchain if the ambient `go` is older.
#   - Python 3 for dlt645-py.
#   - Java 17 + Maven-resolvable deps for dlt376-java (it clones a pinned
#     commit and compiles a driver; needs network on first run).
#   - .NET SDK (8.0 seen) for the four C# harnesses. Each clones a pinned
#     commit and builds a driver (network on first run), or can be pointed at an
#     existing clone via JT32960_UPSTREAM / JT905_UPSTREAM / JT809_UPSTREAM /
#     JTACTIVE_UPSTREAM (its HEAD must equal the pin). The upstreams target
#     net10.0 except jt32960 (netstandard2.0); run.sh retargets a private copy's
#     build to net8.0 without editing any upstream source line.
#   - Network / a populated module cache on first run for the Go modules.
#
# A SKIP means the harness's own prerequisites are missing (it exits 2); it is
# not a pass. Any FAIL (exit 1) makes the whole audit fail.
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"

if [ "$#" -gt 0 ]; then
  targets=("$@")
else
  targets=()
  for d in */; do
    d=${d%/}
    [ -f "$d/run.sh" ] && targets+=("$d")
  done
fi

pass=0; fail=0; skip=0
failed=()
skipped=()
for d in "${targets[@]}"; do
  if [ ! -f "$d/run.sh" ]; then
    echo "SKIP: $d (no run.sh)"
    skip=$((skip + 1)); skipped+=("$d (no run.sh)")
    continue
  fi
  printf '=== %s ===\n' "$d"
  log="$(mktemp)"
  ( cd "$d" && ./run.sh ) >"$log" 2>&1
  rc=$?
  tail -n 3 "$log" | sed 's/^/  /'
  rm -f "$log"
  case "$rc" in
    0)  pass=$((pass + 1)) ;;
    2)  skip=$((skip + 1)); skipped+=("$d (prereq missing)") ;;
    *)  fail=$((fail + 1)); failed+=("$d (exit $rc)") ;;
  esac
done

echo
echo "---- reproducibility audit ----"
echo "PASS=$pass  FAIL=$fail  SKIP=$skip"
if [ "$fail" -gt 0 ]; then
  printf 'FAILED: %s\n' "${failed[@]}"
fi
if [ "$skip" -gt 0 ]; then
  printf 'SKIPPED: %s\n' "${skipped[@]}"
fi
[ "$fail" -eq 0 ] || exit 1
