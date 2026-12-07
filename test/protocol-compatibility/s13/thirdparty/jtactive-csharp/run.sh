#!/usr/bin/env bash
# Regenerate frame.json from the REAL third-party github.com/SmallChi/JTActiveSafety
# (C#) library and diff it against the committed copy.
#
# Upstream is a net10.0 project (LangVersion 13). This machine's SDK is 8.0, so
# after cloning the pinned commit into an external cache dir we RETARGET THE
# COPY's build to net8.0/latest -- a build configuration change only, no source
# line is edited, and the copy is outside the repo tree (rebar3 ct chokes on a
# nested .git). The driver then references it by ProjectReference.
#
# Two directions are exercised (see driver/Program.cs): the library ENCODEs the
# second 6-byte chunk of "alarm.xlsx" (offset 5) -- a vector the golden set does
# not cover -- and DECODEes both of our pinned golden attachment frames.
#
#   usage: ./run.sh
#   exit 0 = PASS (frame.json reproduced), non-zero = FAIL (drift / no toolchain)
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"
PIN="c75e065d27426e30be804f36ec43cb2ce6f42b3c"
CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/unified-mq/s13-jtactive-csharp"
UP="$CACHE/upstream"
DRV="$CACHE/driver"

if ! command -v dotnet >/dev/null 2>&1; then
  echo "SKIP: dotnet SDK not installed; cannot regenerate third-party frame" >&2
  exit 2
fi

# --- fetch pinned upstream (network, once) ---------------------------------
# Offline environments can point JTACTIVE_UPSTREAM at a pre-existing clone of
# the pinned commit; it must be at exactly $PIN or we refuse (no silent drift).
if [ -n "${JTACTIVE_UPSTREAM:-}" ]; then
  [ -d "$JTACTIVE_UPSTREAM/.git" ] || { echo "FAIL: JTACTIVE_UPSTREAM is not a git clone" >&2; exit 1; }
  got="$(git -C "$JTACTIVE_UPSTREAM" rev-parse HEAD 2>/dev/null || true)"
  if [ "$got" != "$PIN" ]; then
    echo "FAIL: JTACTIVE_UPSTREAM HEAD=$got, expected $PIN" >&2
    exit 1
  fi
  UP="$JTACTIVE_UPSTREAM"
elif [ ! -d "$UP/.git" ] || [ "$(git -C "$UP" rev-parse HEAD 2>/dev/null || true)" != "$PIN" ]; then
  echo ">>> fetching SmallChi/JTActiveSafety @ $PIN into $UP (needs network, once)" >&2
  rm -rf "$UP"
  mkdir -p "$CACHE"
  git init -q "$UP"
  git -C "$UP" remote add origin https://github.com/SmallChi/JTActiveSafety.git
  git -C "$UP" fetch -q --depth 1 origin "$PIN"
  git -C "$UP" checkout -q "$PIN"
fi

# --- retarget the working copy's build only (no source edits) --------------
# Never mutate a shared JTACTIVE_UPSTREAM in place: work on a private copy.
if [ "$UP" != "$CACHE/upstream" ] || [ "$(git -C "$CACHE/upstream" rev-parse HEAD 2>/dev/null || true)" != "$PIN" ]; then
  rm -rf "$CACHE/upstream"
  mkdir -p "$CACHE"
  cp -a "$UP" "$CACHE/upstream"
fi
UP="$CACHE/upstream"
PROJ="$UP/src/JTActiveSafety.Protocol/JTActiveSafety.Protocol.csproj"
[ -f "$PROJ" ] || { echo "FAIL: $PROJ not found" >&2; exit 1; }
sed -i 's#<TargetFrameworks>[^<]*</TargetFrameworks>#<TargetFrameworks>net8.0</TargetFrameworks>#; s#<LangVersion>[^<]*</LangVersion>#<LangVersion>latest</LangVersion>#' "$PROJ"

# --- build + run the driver against the pinned sources ---------------------
rm -rf "$DRV"
mkdir -p "$DRV"
cp "$HERE/driver/Driver.csproj" "$HERE/driver/Program.cs" "$DRV/"

export DOTNET_CLI_TELEMETRY_OPTOUT=1
export DOTNET_NOLOGO=1
export DOTNET_SKIP_FIRST_TIME_EXPERIENCE=1

tmp="$(mktemp)"
trap 'rm -f "$tmp"' EXIT
# Build first, then run the built assembly: dotnet build puts build output on
# STDOUT, which would otherwise pollute the JSON we diff.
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
  echo "PASS: SmallChi/JTActiveSafety reproduces frame.json byte-for-byte"
else
  echo "FAIL: frame.json drifted from what the third-party library emits:" >&2
  diff -u frame.json "$tmp" >&2 || true
  exit 1
fi
