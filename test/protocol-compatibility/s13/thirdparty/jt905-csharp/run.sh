#!/usr/bin/env bash
# Regenerate frame.json from the REAL third-party github.com/SmallChi/JT905
# (C#) library and diff it against the committed copy.
#
# Upstream targets net10.0 (LangVersion 13). This machine's SDK is 8.0, so after
# cloning the pinned commit into an external cache dir we RETARGET THE COPY's
# build to net8.0/latest -- a build configuration change only, no source line is
# edited, and the copy is outside the repo tree (rebar3 ct chokes on a nested
# .git). The driver then references it by ProjectReference.
#
# Two directions are exercised (see driver/Program.cs): the library ENCODEs a
# genuine terminal -> platform 0x0200 location report whose message serial 126
# forces 7D/7E escaping, and DECODEes both that frame and our pinned golden
# location vector with its own deserializer.
#
#   usage: ./run.sh
#   exit 0 = PASS (frame.json reproduced), non-zero = FAIL (drift / no toolchain)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"
PIN="8fe20a5ad02ae92dba09710801c4605214f9f464"
CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/unified-mq/s13-jt905-csharp"
UP="$CACHE/upstream"
DRV="$CACHE/driver"

if ! command -v dotnet >/dev/null 2>&1; then
  echo "SKIP: dotnet SDK not installed; cannot regenerate third-party frame" >&2
  exit 2
fi

# --- fetch pinned upstream (network, once) ---------------------------------
# Offline environments can point JT905_UPSTREAM at a pre-existing clone of the
# pinned commit; it must be at exactly $PIN or we refuse (no silent drift).
if [ -n "${JT905_UPSTREAM:-}" ]; then
  [ -d "$JT905_UPSTREAM/.git" ] || { echo "FAIL: JT905_UPSTREAM is not a git clone" >&2; exit 1; }
  got="$(git -C "$JT905_UPSTREAM" rev-parse HEAD 2>/dev/null || true)"
  if [ "$got" != "$PIN" ]; then
    echo "FAIL: JT905_UPSTREAM HEAD=$got, expected $PIN" >&2
    exit 1
  fi
  UP="$JT905_UPSTREAM"
elif [ ! -d "$UP/.git" ] || [ "$(git -C "$UP" rev-parse HEAD 2>/dev/null || true)" != "$PIN" ]; then
  echo ">>> fetching SmallChi/JT905 @ $PIN into $UP (needs network, once)" >&2
  rm -rf "$UP"
  mkdir -p "$CACHE"
  git init -q "$UP"
  git -C "$UP" remote add origin https://github.com/SmallChi/JT905.git
  git -C "$UP" fetch -q --depth 1 origin "$PIN"
  git -C "$UP" checkout -q "$PIN"
fi

# --- retarget the working copy's build only (no source edits) --------------
# The pinned clone may be shared (JT905_UPSTREAM) or the persistent cache; never
# mutate it in place -- work on a private copy inside the cache. Reuse an
# existing private copy when it is already at the pin (avoids a rebuild).
if [ "$UP" != "$CACHE/upstream" ] || [ "$(git -C "$CACHE/upstream" rev-parse HEAD 2>/dev/null || true)" != "$PIN" ]; then
  rm -rf "$CACHE/upstream"
  mkdir -p "$CACHE"
  cp -a "$UP" "$CACHE/upstream"
fi
UP="$CACHE/upstream"
PROPS="$UP/src/Info.props"
[ -f "$PROPS" ] || { echo "FAIL: $PROPS not found" >&2; exit 1; }
sed -i 's#<TargetFramework>[^<]*</TargetFramework>#<TargetFramework>net8.0</TargetFramework>#; s#<LangVersion>[^<]*</LangVersion>#<LangVersion>latest</LangVersion>#' "$PROPS"

# --- build + run the driver against the pinned sources ---------------------
rm -rf "$DRV"
mkdir -p "$DRV"
cp "$HERE/driver/Driver.csproj" "$HERE/driver/Program.cs" "$DRV/"

export DOTNET_CLI_TELEMETRY_OPTOUT=1
export DOTNET_NOLOGO=1
export DOTNET_SKIP_FIRST_TIME_EXPERIENCE=1

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT
# Build first, then run the built assembly: dotnet-run puts build output (and
# hundreds of CS1591 warnings from this upstream) on STDOUT, which would
# otherwise pollute the JSON we diff.
dotnet build "$DRV" -c Release -p:UpstreamDir="$UP" -v q >"$CACHE/build.log" 2>&1 || {
  echo "FAIL: driver failed to build; see $CACHE/build.log" >&2
  tail -n 20 "$CACHE/build.log" >&2 || true
  exit 1
}
DLL="$DRV/bin/Release/net8.0/Driver.dll"
dotnet "$DLL" >"$tmp" 2>"$CACHE/run.log" || {
  echo "FAIL: driver failed to run; see $CACHE/run.log" >&2
  tail -n 20 "$CACHE/run.log" >&2 || true
  exit 1
}

if diff -q "$tmp" frame.json >/dev/null; then
  echo "PASS: SmallChi/JT905 reproduces frame.json byte-for-byte"
else
  echo "FAIL: frame.json drifted from what the third-party library emits:" >&2
  diff -u frame.json "$tmp" >&2 || true
  exit 1
fi
