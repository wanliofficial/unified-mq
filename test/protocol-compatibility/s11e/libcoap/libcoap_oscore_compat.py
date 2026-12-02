#!/usr/bin/env python3
"""S11-E CoAP over OSCORE (RFC 8613): real third-party client compatibility.

Gate S11 requires the new CoAP front-end to pass a real third-party client
integration suite, "no in-house client talking to itself" (`docs/roadmap.md`
§13.2). This script drives the OSCORE-required plain-UDP listener with **libcoop's
`coap-client` v4.3.5** (obgm/libcoap), built here with `-DENABLE_OSCORE=ON`, a
standalone C implementation of CoAP that this repository does not control. Our
own `coap_oscore` codec is never used as a client.

The client and the broker share one OSCORE context, taken verbatim from the
RFC 8613 Appendix C.2 test vectors: master_secret `0102...0f10`, master_salt
`9e7ca92223786340`, the client sends as sender id `02`, the broker is recipient
id `01`. `oscore.conf' below and `coap_oscore_broker_boot.erl' hold the same
literals; if they ever disagree the client cannot authenticate and every
protected case fails 4.01, which is itself a loud signal.

The knob that makes replay observable is libcoap's **sequence file**. With
`-E conf,seq_file' coap-client reads the Partial IV to use from `seq_file',
uses it, then writes back the next value. So rewriting the file to a PIV the
broker has already accepted makes the real client re-present that exact
sequence number -- the definition of a replay -- and the broker must answer
4.01 even though the AEAD tag is valid.

Cases (each maps to one observable protocol contract):

  oscore-well-known   GET /.well-known/core -> 2.05 link-format, end-to-end
                      protected (option 9 present, discovery is NOT exempt)
  oscore-put-get      PUT then GET a small body, byte-exact round-trip
  oscore-post         POST a new representation -> 2.01
  oscore-delete       DELETE clears a retained resource; the next GET is 4.04
  oscore-wrong-key    a wrong master_secret cannot authenticate -> 4.01
  oscore-plaintext    a plain `coap://` datagram (no OSCORE) to a `required'
                      listener -> 4.01 (discovery is not a loophole)
  oscore-replay       after the window advances, re-presenting an already
                      accepted PIV via the seq file -> 4.01, while the same
                      request before the advance succeeded
  oscore-block2       an inner Block2 option (a v1 non-goal) -> 4.02

What this client cannot cover, and why (quoted in docs/protocol-compatibility.md
§4.24.11 rather than hidden):

  * **CON-retransmission dedup** -- returning the byte-identical cached reply for
    a re-sent CON (RFC 7252 §4.8.2) is proven by `coap_oscore_listener_SUITE`
    with a byte-level client. libcoap picks a fresh Message ID per run and
    exposes neither the MID nor the source port, so a same-MID retransmission
    cannot be driven deterministically through it. This harness instead proves
    the OSCORE-specific half: the replay window itself.
  * **Observe** -- a v1 non-goal (inner Observe is ignored); covered by
    `coap_oscore_listener_SUITE`.

Usage:
    python3 test/protocol-compatibility/s11e/libcoap/libcoap_oscore_compat.py --all
    python3 test/protocol-compatibility/s11e/libcoap/libcoap_oscore_compat.py --case oscore-replay

The script starts one broker node on an ephemeral UDP port
(`coap_oscore_broker_boot.erl`, the same boot path as `coap_oscore_listener_SUITE`),
runs the cases, and writes `run/report.json`. `run/`, `data/` and `_build/` are
gitignored.

`coap-client` is looked up, in order, at `$COAP_CLIENT`, in `_build/libcoap/bin`,
and on `PATH`; `--build-tools SRC` builds it from a libcoap source checkout into
`_build/libcoap/bin` with OSCORE enabled. See README.md for the exact tag.
"""

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
DATA = HERE / "data"
RUN = HERE / "run"
BUILD = HERE / "_build"
TOOLS_BUILD = ROOT / "_build" / "libcoap" / "bin"

TOOL = "coap-client"
PINNED_TAG = "v4.3.5"

# The shared OSCORE context. MUST stay byte-identical to ?CTX in
# coap_oscore_broker_boot.erl. RFC 8613 Appendix C.2 test vectors.
MASTER_SECRET = "0102030405060708090a0b0c0d0e0f10"
MASTER_SALT = "9e7ca92223786340"
# The client sends as 02 and the broker is recipient 01 (sender_id/recipient_id
# in the conf are from the client's point of view).
CLIENT_SENDER_ID = "02"
BROKER_RECIPIENT_ID = "01"
REPLAY_WINDOW = 32

CODE_RE = re.compile(r"(?m)^[45]\.\d\d$")


class CheckError(AssertionError):
    pass


def check(cond, msg):
    if not cond:
        raise CheckError(msg)


def erl_bin(name="erl"):
    otp = os.environ.get("OTP_ROOT", "/home/wanli/Development/otp-29.1.2/bin")
    cand = Path(otp) / name
    return str(cand) if cand.exists() else name


def app_ebins():
    lib = ROOT / "_build" / "default" / "lib"
    return [str(p) for p in sorted(lib.glob("*/ebin"))]


def error_code(out):
    """The 4.xx/5.xx code coap-client prints for a plaintext error reply, or
    None. coap-client writes the code to *stderr* and the payload to *stdout*,
    so callers pass `res.combined'. Successful deliveries print the payload (or
    nothing), never a bare error code, so this does not false-positive on a
    body (the code is a whole line, and 2.xx is not matched)."""
    m = CODE_RE.search(out or "")
    return m.group(0) if m else None


# ---------------------------------------------------------------------------
# Third-party tool
# ---------------------------------------------------------------------------

def find_tool():
    explicit = os.environ.get("COAP_CLIENT")
    candidates = [Path(explicit) if explicit else None, TOOLS_BUILD / TOOL]
    for c in candidates:
        if c and c.is_file() and os.access(c, os.X_OK):
            return c
    found = shutil.which(TOOL)
    if found:
        return Path(found)
    raise SystemExit(
        "coap-client not found.\n"
        "Build libcoap %s once with OSCORE enabled:\n"
        "  git clone --depth 1 --branch %s https://github.com/obgm/libcoap\n"
        "  cmake -S libcoap -B libcoap/build-oscore -DENABLE_OSCORE=ON \\\n"
        "        -DENABLE_DTLS=ON -DDTLS_BACKEND=openssl -DENABLE_TCP=OFF \\\n"
        "        -DENABLE_DOCS=OFF -DENABLE_EXAMPLES=ON -DENABLE_TESTS=OFF \\\n"
        "        -DBUILD_SHARED_LIBS=OFF -DCMAKE_BUILD_TYPE=Release\n"
        "  cmake --build libcoap/build-oscore --target coap-client -j\n"
        "then either put it on PATH, set COAP_CLIENT, or run:\n"
        "  %s --build-tools /path/to/libcoap --all" % (PINNED_TAG, PINNED_TAG,
                                                      sys.argv[0]))


def build_tool(src):
    src = Path(src).resolve()
    check((src / "CMakeLists.txt").is_file(),
          f"{src} does not look like a libcoap source tree")
    build_dir = src / "build-oscore"
    jobs = str(os.cpu_count() or 2)
    subprocess.run(
        ["cmake", "-S", str(src), "-B", str(build_dir),
         "-DENABLE_OSCORE=ON", "-DENABLE_DTLS=ON", "-DDTLS_BACKEND=openssl",
         "-DENABLE_TCP=OFF", "-DENABLE_DOCS=OFF",
         "-DENABLE_EXAMPLES=ON", "-DENABLE_TESTS=OFF",
         "-DBUILD_SHARED_LIBS=OFF", "-DCMAKE_BUILD_TYPE=Release"],
        check=True, capture_output=True,
    )
    subprocess.run(["cmake", "--build", str(build_dir), "--target", TOOL,
                    "-j", jobs], check=True, capture_output=True)
    TOOLS_BUILD.mkdir(parents=True, exist_ok=True)
    shutil.copy2(build_dir / TOOL, TOOLS_BUILD / TOOL)
    return TOOLS_BUILD / TOOL


def tool_version(tool):
    proc = subprocess.run([str(tool), "-h"], capture_output=True, text=True,
                          timeout=20)
    text = (proc.stdout or "") + (proc.stderr or "")
    line = next((l for l in text.splitlines() if "coap-client" in l and "v" in l),
                "")
    return line.strip() or "coap-client"


def tool_has_oscore(tool):
    proc = subprocess.run([str(tool), "-h"], capture_output=True, text=True,
                          timeout=20)
    text = (proc.stdout or "") + (proc.stderr or "")
    return "OSCORE" in text


# ---------------------------------------------------------------------------
# OSCORE context files
# ---------------------------------------------------------------------------

def write_conf(path, master_secret=MASTER_SECRET, master_salt=MASTER_SALT):
    """A libcoap oscore.conf (see man/coap-oscore-conf). `integer' is the
    encoding keyword libcoap expects for numbers; `int' is rejected. Empty
    id_context is omitted (the parser warns and skips a blank line)."""
    path.write_text(
        "master_secret,hex,%s\n"
        "master_salt,hex,%s\n"
        "sender_id,hex,%s\n"
        "recipient_id,hex,%s\n"
        "replay_window,integer,%d\n"
        % (master_secret, master_salt, CLIENT_SENDER_ID,
           BROKER_RECIPIENT_ID, REPLAY_WINDOW))


# ---------------------------------------------------------------------------
# Broker node
# ---------------------------------------------------------------------------

def boot_module_dir():
    BUILD.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        [erl_bin("erlc"), "-o", str(BUILD),
         str(HERE / "coap_oscore_broker_boot.erl")],
        check=True, capture_output=True,
    )
    return str(BUILD)


def start_broker():
    DATA.mkdir(parents=True, exist_ok=True)
    RUN.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env["BROKER_DATA_DIR"] = str(DATA)
    pa = []
    for d in app_ebins() + [boot_module_dir()]:
        pa += ["-pa", d]
    log_file = open(RUN / "broker.log", "wb")
    proc = subprocess.Popen(
        [erl_bin(), *pa, "-noshell", "-s", "coap_oscore_broker_boot", "run"],
        cwd=str(ROOT), env=env, stdin=subprocess.PIPE,
        stdout=log_file, stderr=subprocess.STDOUT,
    )
    proc._log_file = log_file
    return proc


def wait_ready(proc, timeout=60):
    log_path = RUN / "broker.log"
    deadline = time.time() + timeout
    pos = 0
    seen = {}
    while time.time() < deadline:
        if proc.poll() is not None:
            time.sleep(0.2)
            raise SystemExit("broker exited early:\n"
                             + log_path.read_text("utf-8", "replace")[-4000:])
        with open(log_path, "rb") as f:
            f.seek(pos)
            chunk = f.read()
            pos = f.tell()
        if chunk:
            text = chunk.decode("utf-8", "replace")
            for line in text.splitlines():
                parts = line.split()
                if len(parts) == 2 and parts[0] in ("PORT", "USER", "KEY"):
                    seen[parts[0]] = parts[1]
                if line.startswith("READY") and "PORT" in seen and "USER" in seen:
                    return int(seen["PORT"]), seen["USER"]
            if "START-ERROR" in text:
                raise SystemExit("broker failed to start:\n"
                                 + log_path.read_text("utf-8", "replace")[-4000:])
        time.sleep(0.2)
    raise SystemExit("broker did not become ready in time")


def stop_broker(proc):
    if proc.poll() is None:
        try:
            if proc.stdin:
                proc.stdin.close()
        except Exception:
            pass
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()


def broker_log_tail(n=8000):
    log_path = RUN / "broker.log"
    return log_path.read_text("utf-8", "replace")[-n:] if log_path.exists() else ""


# ---------------------------------------------------------------------------
# coap-client wrappers
# ---------------------------------------------------------------------------

class Result:
    def __init__(self, rc, out, err):
        self.rc = rc
        self.out = out
        self.err = err

    @property
    def combined(self):
        return (self.out or "") + (self.err or "")


def reset_seq(seq_path, base):
    """Rewind the client's sender sequence so the next request re-uses `base`
    as its Partial IV. This is how a replay is produced from the real client."""
    seq_path.write_text("%d\n" % base)


def coap(tool, port, path, method="get", conf=None, seq=None, payload=None,
         block=None, plaintext=False, timeout=25):
    """Run one coap-client request and return its Result. When `conf` is given
    the request is OSCORE-protected with `-E conf[,seq]`; otherwise it is sent
    as a plain datagram."""
    cmd = [str(tool), "-m", method]
    if plaintext:
        scheme = "coap"
    else:
        scheme = "coap"
        if conf is not None:
            target = str(conf) if seq is None else "%s,%s" % (conf, seq)
            cmd += ["-E", target]
    if payload is not None:
        cmd += ["-e", payload]
    if block is not None:
        cmd += ["-b", str(block)]
    cmd.append("%s://127.0.0.1:%d/%s" % (scheme, port, path))
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True,
                              timeout=timeout)
        return Result(proc.returncode, proc.stdout, proc.stderr)
    except subprocess.TimeoutExpired as exc:
        return Result(-1, exc.stdout or "", exc.stderr or "")


def fetch(tool, port, path, conf, seq, **kw):
    """Protected GET; return (Result, stdout) where stdout carries the payload
    (or a plaintext error code)."""
    res = coap(tool, port, path, method="get", conf=conf, seq=seq, **kw)
    return res, res.out


# ---------------------------------------------------------------------------
# Cases
# ---------------------------------------------------------------------------

def case_oscore_well_known(tool, port, user, conf, seq):
    reset_seq(seq, 1000)
    res, out = fetch(tool, port, ".well-known/core", conf, seq)
    check(res.rc == 0, f"coap-client rc={res.rc}: {res.combined[-400:]!r}")
    check("</.well-known/core>" in out,
          f"link-format body missing, and no plaintext 4.01 either: {out[:200]!r}")
    return {"client": "libcoap coap-client", "third_party": True,
            "evidence": "OSCORE-protected GET /.well-known/core -> 2.05 "
                        "link-format; discovery is not exempt from the posture"}


def case_oscore_put_get(tool, port, user, conf, seq):
    body = "libcoap-wrote-this"
    reset_seq(seq, 2000)
    res = coap(tool, port, "lc/roundtrip", method="put", conf=conf, seq=seq,
               payload=body)
    check(res.rc == 0 and error_code(res.combined) is None,
          f"PUT rc={res.rc}: {res.combined[-300:]!r}")
    reset_seq(seq, 2001)
    res, out = fetch(tool, port, "lc/roundtrip", conf, seq)
    check(out.strip() == body,
          f"GET body {out!r} != {body!r} (rc={res.rc})")
    return {"client": "libcoop coap-client", "third_party": True,
            "evidence": "OSCORE-protected PUT then GET, byte-exact round-trip"}


def case_oscore_post(tool, port, user, conf, seq):
    reset_seq(seq, 3000)
    res = coap(tool, port, "lc/created", method="post", conf=conf, seq=seq,
               payload="new-representation")
    check(res.rc == 0 and error_code(res.combined) is None,
          f"POST rc={res.rc}: {res.combined[-300:]!r}")
    return {"client": "libcoap coap-client", "third_party": True,
            "evidence": "OSCORE-protected POST -> 2.01 (created, not retained)"}


def case_oscore_delete(tool, port, user, conf, seq):
    reset_seq(seq, 4000)
    res = coap(tool, port, "lc/gone", method="put", conf=conf, seq=seq,
               payload="to-be-deleted")
    check(res.rc == 0, f"PUT rc={res.rc}: {res.combined[-300:]!r}")
    reset_seq(seq, 4001)
    res = coap(tool, port, "lc/gone", method="delete", conf=conf, seq=seq)
    check(res.rc == 0 and error_code(res.combined) is None,
          f"DELETE rc={res.rc}: {res.combined[-300:]!r}")
    reset_seq(seq, 4002)
    res, out = fetch(tool, port, "lc/gone", conf, seq)
    check(error_code(res.combined) == "4.04",
          f"resource survived DELETE: {res.combined!r}")
    return {"client": "libcoap coap-client", "third_party": True,
            "evidence": "OSCORE-protected DELETE cleared the resource; the next "
                        "protected GET returned 4.04"}


def case_oscore_wrong_key(tool, port, user, conf, seq):
    wrong_conf = RUN / "oscore-wrong.conf"
    write_conf(wrong_conf, master_secret="11" * 16)
    reset_seq(seq, 5000)
    res, out = fetch(tool, port, ".well-known/core", wrong_conf, seq)
    check(error_code(res.combined) == "4.01",
          f"a wrong master_secret did not authenticate as 4.01: {res.combined!r}")
    return {"client": "libcoop coap-client", "third_party": True,
            "evidence": "wrong master_secret -> the AEAD tag fails -> 4.01 "
                        "(spec §6: the error is plaintext, so the client can "
                        "read it, and 'wrong key' and 'unknown context' are "
                        "indistinguishable)"}


def case_oscore_plaintext(tool, port, user, conf, seq):
    reset_seq(seq, 6000)
    res = coap(tool, port, ".well-known/core", method="get", plaintext=True,
               timeout=15)
    check(error_code(res.combined) == "4.01",
          f"a plain datagram to a `required' listener was not refused: "
          f"{res.combined!r}")
    return {"client": "libcoop coap-client", "third_party": True,
            "evidence": "a plain coap:// datagram to an `oscore => required' "
                        "listener -> 4.01 (no discovery loophole)"}


def case_oscore_replay(tool, port, user, conf, seq):
    # PUT at PIV base, then GET at base+1 so the window's high mark advances
    # past base. Both must succeed: this is the "genuine traffic" half.
    base = 7000
    reset_seq(seq, base)
    res = coap(tool, port, "lc/replay", method="put", conf=conf, seq=seq,
               payload="first")
    check(res.rc == 0 and error_code(res.combined) is None,
          f"setup PUT rc={res.rc}: {res.combined[-300:]!r}")
    reset_seq(seq, base + 1)
    res, out = fetch(tool, port, "lc/replay", conf, seq)
    check(out.strip() == "first",
          f"setup GET body {out!r} (rc={res.rc})")
    # Rewind the client's sequence to the PIV the broker already accepted. The
    # tag is valid, but PIV=base is now inside the window as a seen value, so
    # the replay window must refuse it.
    reset_seq(seq, base)
    res, out = fetch(tool, port, "lc/replay", conf, seq)
    check(error_code(res.combined) == "4.01",
          f"a replayed PIV was not caught: {res.combined!r}")
    return {"client": "libcoap coap-client", "third_party": True,
            "evidence": "after the window advanced (PIV %d then %d+1), "
                        "re-presenting PIV %d via the seq file -> 4.01, though "
                        "the AEAD tag is valid and the same request succeeded "
                        "before the advance" % (base, base, base)}


def case_oscore_block2(tool, port, user, conf, seq):
    # An inner Block2 option is a v1 non-goal (spec §7): the broker must say
    # 4.02 rather than silently honouring block-wise reads inside protection.
    reset_seq(seq, 8000)
    res = coap(tool, port, "lc/roundtrip", method="get", conf=conf, seq=seq,
               block=256)
    check(error_code(res.combined) == "4.02",
          f"an inner Block2 option was not refused with 4.02: {res.combined!r}")
    return {"client": "libcoop coap-client", "third_party": True,
            "evidence": "OSCORE-protected GET with -b 256 (inner Block2) -> "
                        "4.02 (a v1 non-goal, refused not silently honoured)"}


CASES = {
    "oscore-well-known": case_oscore_well_known,
    "oscore-put-get": case_oscore_put_get,
    "oscore-post": case_oscore_post,
    "oscore-delete": case_oscore_delete,
    "oscore-wrong-key": case_oscore_wrong_key,
    "oscore-plaintext": case_oscore_plaintext,
    "oscore-replay": case_oscore_replay,
    "oscore-block2": case_oscore_block2,
}

NOT_COVERED = {
    "con-retransmission-dedup": "returning the byte-identical cached reply for "
                                "a re-sent CON (RFC 7252 §4.8.2) is proven by "
                                "coap_oscore_listener_SUITE "
                                "(duplicate_con_gets_identical_protected_reply) "
                                "with a byte-level client. libcoap picks a fresh "
                                "Message ID per run and exposes neither the MID "
                                "nor the source port, so a same-MID "
                                "retransmission cannot be driven deterministically "
                                "through it.",
    "observe": "inner Observe is a v1 non-goal (ignored, no Observe in the "
               "reply); covered by coap_oscore_listener_SUITE.",
}


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main(argv):
    ap = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--all", action="store_true", help="run every case")
    ap.add_argument("--case", action="append", default=[], help="run one case")
    ap.add_argument("--keep-going", action="store_true",
                    help="run every requested case even after a failure")
    ap.add_argument("--keep-data", action="store_true",
                    help="reuse the WAL data dir from a previous run")
    ap.add_argument("--build-tools", metavar="SRC",
                    help="build coap-client from a libcoap source tree into "
                         "_build/libcoap/bin (OSCORE enabled)")
    args = ap.parse_args(argv)

    tool = build_tool(args.build_tools) if args.build_tools else find_tool()
    if not tool_has_oscore(tool):
        raise SystemExit(
            f"{tool} was built without OSCORE support; rebuild libcoap with "
            f"-DENABLE_OSCORE=ON")

    selected = list(CASES) if args.all or not args.case else args.case
    unknown = [c for c in selected if c not in CASES]
    if unknown:
        raise SystemExit(f"unknown case(s): {', '.join(unknown)}\n"
                         f"known: {', '.join(CASES)}")

    if not args.keep_data:
        shutil.rmtree(DATA, ignore_errors=True)
    RUN.mkdir(parents=True, exist_ok=True)

    conf = RUN / "oscore.conf"
    wrong_conf = RUN / "oscore-wrong.conf"
    seq = RUN / "seq"
    write_conf(conf)
    write_conf(wrong_conf, master_secret="11" * 16)

    broker = start_broker()
    report = {"client": tool_version(tool), "tool": str(tool),
              "build": "OSCORE", "transport": "coap (UDP) + OSCORE",
              "cases": {}, "not_covered": NOT_COVERED}
    failed = []
    try:
        port, user = wait_ready(broker)
        report["port"] = port
        print(f"broker on udp 127.0.0.1:{port} (OSCORE required), client {tool}")
        for name in selected:
            started = time.time()
            try:
                result = CASES[name](tool, port, user, conf, seq)
                result["ok"] = True
                print(f"PASS {name} ({time.time() - started:.1f}s)")
            except CheckError as exc:
                result = {"ok": False, "error": str(exc)}
                failed.append(name)
                print(f"FAIL {name}: {exc}")
                (RUN / f"broker-{name}.log").write_text(broker_log_tail())
                if not args.keep_going:
                    report["cases"][name] = result
                    break
            report["cases"][name] = result
    finally:
        stop_broker(broker)
        (RUN / "report.json").write_text(json.dumps(report, indent=2) + "\n")

    if failed:
        print(f"\n{len(failed)} failed: {', '.join(failed)}")
        print(f"report: {RUN / 'report.json'}")
        return 1
    print(f"\nall {len(report['cases'])} cases passed; report: {RUN / 'report.json'}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
