#!/usr/bin/env python3
"""S11-D CoAP over DTLS: real third-party client compatibility, certificate mode.

S11-C proved the PSK half of `coaps` with libcoap's `coap-client`. S11-D adds
certificate / mTLS, and this harness proves that half the same way: a **real
`coap-client` v4.3.5** (obgm/libcoap, a standalone C implementation of CoAP this
repository does not control) hands a real X.509 client certificate to a real
UnifiedMQ node whose only listener is DTLS in cert mode. Our own `coap_codec` is
never used as a client on this side of the socket.

Every case speaks `coaps` with PKI (`-c cert -j key -C ca`). The node is booted
with the **shared `broker_security.tls` block** -- the same certificate and CA
MQTT/WSS read -- and `verify => verify_peer` + `fail_if_no_peer_cert => true`,
the forced-mTLS posture. Identity is the client certificate's subject CN,
looked up in the same `users` table PSK uses; `lc-dev` is the one user.

Cases (each maps to one observable contract):

  mtls-well-known        GET /.well-known/core -> 2.05 link-format over mTLS
  mtls-put-get           PUT then GET a small body, byte-exact round-trip
  mtls-block2-large-read a 3000-byte body (above any single datagram) is written
                         block-wise and read back byte-exact, so Block2 works
                         over mTLS too
  mtls-unknown-cn        a CA-signed certificate whose CN is not a username is
                         admitted by TLS but refused by admission: no response
  mtls-no-client-cert    with fail_if_no_peer_cert=true, no certificate means no
                         handshake
  mtls-wrong-ca          a certificate from a different CA never handshakes
  mtls-plaintext-rejected a plain coap:// datagram to the DTLS port is dropped

What this client cannot cover, and why (stated in
docs/protocol-compatibility.md §4.24.10 rather than hidden):

  * `verify_none` encryption-only -- it is a different server posture (no client
    certificate requested), so it cannot run against this node. Covered by
    `coap_dtls_cert_SUITE:verify_none_is_encryption_only`.
  * Observe notifications, ACL allow/deny, tenant isolation -- covered by
    `coap_dtls_cert_SUITE` with a byte-level client; this harness measures the
    wire-level third-party handshake and request path.
  * OSCORE -- not implemented (ADR-031 non-goal; separate future spec).

Usage:
    python3 test/protocol-compatibility/s11d/libcoap/libcoap_cert_compat.py --all
    python3 .../libcoap_cert_compat.py --case mtls-put-get

`coap-client` is looked up, in order, at `$COAP_CLIENT`, in `_build/libcoap/bin`,
and on `PATH`; `--build-tools SRC` builds it from a libcoap source checkout into
`_build/libcoap/bin`. libcoap needs a DTLS backend; if GnuTLS headers are absent
it can be built against OpenSSL with `-DDTLS_BACKEND=openssl` (see README.md).
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[3]
DATA = HERE / "data"
RUN = HERE / "run"
CERTS = HERE / "certs"
BUILD = HERE / "_build"
TOOLS_BUILD = ROOT / "_build" / "libcoap" / "bin"

TOOL = "coap-client"
PINNED_TAG = "v4.3.5"
# A refused handshake / refused admission is a *silent* drop, so libcoap
# retransmits until we cut it off.
NEGATIVE_TIMEOUT = 10


class CheckError(AssertionError):
    pass


def check(cond, msg):
    if not cond:
        raise CheckError(msg)


def erl_bin(name="erl"):
    """Locate `erl`/`erlc`, tolerating OTP_ROOT being the install root or its bin dir.

    Getting this wrong is not a cosmetic issue: falling back to another OTP on
    PATH makes the VM unable to load this project's beams, and the symptom is a
    confusing `beam_load.c: corrupt atom table` rather than a version error.
    """
    env_root = os.environ.get("OTP_ROOT")
    if env_root:
        p = Path(env_root)
        candidates = [p / name, p / "bin" / name]
    else:
        candidates = [Path("/home/wanli/Development/otp-29.1.2/bin") / name]
    for c in candidates:
        if c.exists():
            return str(c)
    return name


def app_ebins():
    lib = ROOT / "_build" / "default" / "lib"
    return [str(p) for p in sorted(lib.glob("*/ebin"))]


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
        "Build libcoap %s once with:\n"
        "  git clone --depth 1 --branch %s https://github.com/obgm/libcoap\n"
        "  cmake -S libcoap -B libcoap/build -DENABLE_DTLS=ON "
        "-DDTLS_BACKEND=openssl -DENABLE_TCP=OFF \\\n"
        "        -DENABLE_DOCS=OFF -DENABLE_EXAMPLES=ON -DENABLE_TESTS=OFF \\\n"
        "        -DBUILD_SHARED_LIBS=OFF -DCMAKE_BUILD_TYPE=Release\n"
        "  cmake --build libcoap/build --target coap-client -j\n"
        "then set COAP_CLIENT, or run with --build-tools /path/to/libcoap"
        % (PINNED_TAG, PINNED_TAG))


def build_tool(src):
    src = Path(src).resolve()
    check((src / "CMakeLists.txt").is_file(),
          f"{src} does not look like a libcoap source tree")
    build_dir = src / "build"
    jobs = str(os.cpu_count() or 2)
    subprocess.run(
        ["cmake", "-S", str(src), "-B", str(build_dir),
         "-DENABLE_DTLS=ON", "-DDTLS_BACKEND=openssl", "-DENABLE_TCP=OFF",
         "-DENABLE_DOCS=OFF", "-DENABLE_EXAMPLES=ON", "-DENABLE_TESTS=OFF",
         "-DBUILD_SHARED_LIBS=OFF", "-DCMAKE_BUILD_TYPE=Release"],
        check=True, capture_output=True,
    )
    subprocess.run(["cmake", "--build", str(build_dir), "--target", TOOL,
                    "-j", jobs], check=True, capture_output=True)
    TOOLS_BUILD.mkdir(parents=True, exist_ok=True)
    shutil.copy2(build_dir / TOOL, TOOLS_BUILD / TOOL)
    return TOOLS_BUILD / TOOL


def tool_capabilities(tool):
    proc = subprocess.run([str(tool), "-h"], capture_output=True, text=True,
                          timeout=20)
    text = (proc.stdout or "") + (proc.stderr or "")
    version = next((l.strip() for l in text.splitlines()
                    if "coap-client" in l and "v" in l), "coap-client")
    return version, ("DTLS" in text and "PKI" in text)


# ---------------------------------------------------------------------------
# Certificates (throwaway, generated per run; nothing checked in)
# ---------------------------------------------------------------------------

def openssl(*args):
    subprocess.run(["openssl", *args], check=True, capture_output=True)


def open_ext(path, text):
    path.write_text(text)


def gen_certs():
    """CA + server cert + client certs. Ephemeral: rebuilt on every run."""
    shutil.rmtree(CERTS, ignore_errors=True)
    CERTS.mkdir(parents=True)
    c = CERTS

    def ca(name, cn):
        key, crt = c / f"{name}.key", c / f"{name}.crt"
        openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                "-subj", f"/CN={cn}",
                "-addext", "basicConstraints=critical,CA:TRUE",
                "-keyout", str(key), "-out", str(crt))
        return crt, key

    def leaf(name, cn, ca_crt, ca_key, ext_text):
        ext = c / f"{name}.ext"
        open_ext(ext, ext_text)
        key, csr, crt = c / f"{name}.key", c / f"{name}.csr", c / f"{name}.crt"
        openssl("req", "-newkey", "rsa:2048", "-nodes", "-subj", f"/CN={cn}",
                "-keyout", str(key), "-out", str(csr))
        # `openssl x509 -req` does NOT copy the CSR extensions: the explicit
        # `-extfile` is what puts SAN/EKU on the certificate. Without it the
        # client's hostname check fails and it looks like a broker bug.
        openssl("x509", "-req", "-in", str(csr), "-CA", str(ca_crt),
                "-CAkey", str(ca_key), "-CAcreateserial", "-days", "1",
                "-extfile", str(ext), "-out", str(crt))
        return crt, key

    def client(name, cn, ca_crt, ca_key):
        crt, key = leaf(name, cn, ca_crt, ca_key,
                        "basicConstraints=CA:FALSE\n"
                        "extendedKeyUsage=clientAuth\n")
        # Carry the CA with the pair: `coap()` needs it as `-C`, and passing it
        # here beats a module-level global that every caller has to know about.
        return crt, key, ca_crt

    ca_crt, ca_key = ca("ca", "UMS CoAP Cert Harness CA")
    server = leaf("server", "localhost", ca_crt, ca_key,
                  "basicConstraints=CA:FALSE\n"
                  "subjectAltName=DNS:localhost,IP:127.0.0.1\n"
                  "extendedKeyUsage=serverAuth\n")
    server = server + (ca_crt,)
    rogue_ca_crt, rogue_ca_key = ca("rogue-ca", "UMS CoAP Cert Harness Rogue CA")
    return {
        "ca": ca_crt,
        "server": server,
        "clients": {
            "lc-dev": client("client-lc-dev", "lc-dev", ca_crt, ca_key),
            # CA-signed, but the CN is not a username in the node's table.
            "nobody": client("client-nobody", "nobody", ca_crt, ca_key),
            # Same CN as the good client, signed by a CA the server does not
            # trust: distinguishes "CN checked" from "chain checked".
            "rogue": client("client-rogue", "lc-dev", rogue_ca_crt,
                            rogue_ca_key),
        },
    }


def load_certs():
    """Reconstruct the cert set a previous run left in `certs/`.

    The layout is deterministic (that is why `gen_certs` needs no manifest), so
    `--keep-certs` just re-derives the same paths and fails loudly when one is
    missing -- silently generating a fresh set would make "reuse" a lie.
    """
    ca = CERTS / "ca.crt"
    needed = {
        "ca": ca,
        "server": (CERTS / "server.crt", CERTS / "server.key", ca),
        "clients": {
            "lc-dev": (CERTS / "client-lc-dev.crt",
                       CERTS / "client-lc-dev.key", ca),
            "nobody": (CERTS / "client-nobody.crt",
                       CERTS / "client-nobody.key", ca),
            "rogue": (CERTS / "client-rogue.crt",
                      CERTS / "client-rogue.key", CERTS / "rogue-ca.crt"),
        },
    }
    files = [needed["ca"], *needed["server"]]
    for triple in needed["clients"].values():
        files += list(triple)
    missing = [str(f) for f in files if not f.is_file()]
    if missing:
        raise SystemExit("--keep-certs: missing certificate file(s):\n  "
                         + "\n  ".join(missing)
                         + "\nrun once without --keep-certs to generate them")
    return needed


# ---------------------------------------------------------------------------
# Broker node
# ---------------------------------------------------------------------------

def boot_module_dir():
    BUILD.mkdir(parents=True, exist_ok=True)
    subprocess.run(
        [erl_bin("erlc"), "-o", str(BUILD),
         str(HERE / "coap_dtls_cert_broker_boot.erl")],
        check=True, capture_output=True,
    )
    return str(BUILD)


def start_broker(certs):
    DATA.mkdir(parents=True, exist_ok=True)
    RUN.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ)
    env["BROKER_DATA_DIR"] = str(DATA)
    env["TLS_CERT"] = str(certs["server"][0])
    env["TLS_KEY"] = str(certs["server"][1])
    env["TLS_CA"] = str(certs["ca"])
    pa = []
    for d in app_ebins() + [boot_module_dir()]:
        pa += ["-pa", d]
    log_file = open(RUN / "broker.log", "wb")
    proc = subprocess.Popen(
        [erl_bin(), *pa, "-noshell", "-s",
         "coap_dtls_cert_broker_boot", "run"],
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
                if len(parts) == 2 and parts[0] in ("PORT", "CN"):
                    seen[parts[0]] = parts[1]
                if line.startswith("READY") and "PORT" in seen:
                    return int(seen["PORT"]), seen["CN"]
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


def log_size():
    log_path = RUN / "broker.log"
    return log_path.stat().st_size if log_path.exists() else 0


def log_since(pos):
    log_path = RUN / "broker.log"
    with open(log_path, "rb") as f:
        f.seek(pos)
        return f.read().decode("utf-8", "replace")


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


def coap(tool, port, path, cert=None, method="get", payload=None,
         payload_file=None, block=None, outfile=None, timeout=25):
    """One coap-client request over coaps with a client certificate."""
    cmd = [str(tool), "-m", method]
    if cert is not None:
        crt, key, ca = cert
        cmd += ["-c", str(crt), "-j", str(key), "-C", str(ca)]
    if payload is not None:
        cmd += ["-e", payload]
    if payload_file is not None:
        cmd += ["-f", str(payload_file)]
    if block is not None:
        cmd += ["-b", str(block)]
    if outfile is not None:
        cmd += ["-o", str(outfile)]
    cmd.append(f"coaps://127.0.0.1:{port}/{path}")
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True,
                              timeout=timeout)
        return Result(proc.returncode, proc.stdout, proc.stderr)
    except subprocess.TimeoutExpired as exc:
        return Result(-1, exc.stdout or "", exc.stderr or "")


def fetch_bytes(tool, port, path, cert, **kw):
    tmp = RUN / f"get-{abs(hash((path, time.time()))) & 0xffffff}.bin"
    res = coap(tool, port, path, cert=cert, method="get", outfile=tmp, **kw)
    data = tmp.read_bytes() if tmp.exists() else b""
    if tmp.exists():
        tmp.unlink()
    return res, data


def handshake_ok(res):
    return res.rc == 0 and "cannot send CoAP pdu" not in res.combined


# ---------------------------------------------------------------------------
# Cases
# ---------------------------------------------------------------------------

def case_mtls_well_known(tool, port, certs):
    res, data = fetch_bytes(tool, port, ".well-known/core",
                            certs["clients"]["lc-dev"])
    check(res.rc == 0, f"coap-client rc={res.rc}: {res.combined[-400:]!r}")
    check(b"</.well-known/core>" in data,
          f"link-format body missing: {data[:200]!r}")
    return {"client": "libcoap coap-client", "third_party": True,
            "evidence": "mTLS handshake with a CA-signed client cert + GET "
                        "/.well-known/core -> 2.05 link-format"}


def case_mtls_put_get(tool, port, certs):
    cert = certs["clients"]["lc-dev"]
    body = b"libcoap-mtls-wrote-this"
    res = coap(tool, port, "lc/mtls-roundtrip", cert=cert, method="put",
               payload=body.decode())
    check(res.rc == 0, f"PUT rc={res.rc}: {res.combined[-400:]!r}")
    res, data = fetch_bytes(tool, port, "lc/mtls-roundtrip", cert)
    check(data == body, f"GET body {data!r} != {body!r} (rc={res.rc})")
    return {"client": "libcoap coap-client", "third_party": True,
            "evidence": "PUT then GET a 25-byte body over mTLS, byte-exact "
                        "round-trip (the CN became the principal, so the "
                        "write was authorized)"}


def case_mtls_block2_large_read(tool, port, certs):
    cert = certs["clients"]["lc-dev"]
    body = (bytes(range(256)) * 12)[:3000]
    src = RUN / "mtls-block2-body.bin"
    src.write_bytes(body)
    # `-b` makes the client ask for block-wise transfer. Without it the server
    # would answer with one 3000-byte datagram, which libcoap's receive PDU
    # (~1.1 KB) drops before we ever see it -- that is a client limit, not a
    # server one, and quietly shrinking the body would hide Block2 entirely.
    res = coap(tool, port, "lc/mtls-large", cert=cert, method="put",
               payload_file=src, block=512)
    check(res.rc == 0,
          f"block-wise PUT rc={res.rc}: {res.combined[-400:]!r}")
    res, data = fetch_bytes(tool, port, "lc/mtls-large", cert, block=512)
    check(len(data) == len(body),
          f"read back {len(data)} bytes, expected {len(body)} (Block2 over "
          f"mTLS lost data): {res.combined[-300:]!r}")
    check(data == body, "3000-byte body read back byte-differs from the write")
    src.unlink()
    return {"client": "libcoap coap-client", "third_party": True,
            "evidence": "3000-byte body (above one datagram) written "
                        "block-wise and read back byte-exact, so Block2 "
                        "responses work over mTLS too"}


def case_mtls_unknown_cn(tool, port, certs):
    pos = log_size()
    res = coap(tool, port, ".well-known/core",
               cert=certs["clients"]["nobody"], timeout=NEGATIVE_TIMEOUT)
    check(not handshake_ok(res),
          "a CA-signed certificate whose CN is not a username produced a "
          "response: admission is not checking the CN against the users table")
    # The client alone cannot tell "TLS failed" from "TLS worked, admission
    # refused", so require the server-side record of the refusal.
    tail = log_since(pos)
    check("unknown_principal" in tail,
          "the node did not record an unknown_principal refusal, so this case "
          f"only proves the socket closed for some reason: {tail[-400:]!r}")
    return {"client": "libcoap coap-client", "third_party": True,
            "evidence": "CA-signed cert with CN=nobody: the TLS handshake "
                        "completes (valid chain) and the node logs "
                        "`coap dtls session refused (unknown_principal)`, so "
                        "no CoAP response arrives; CN=lc-dev succeeds in the "
                        "same run"}


def case_mtls_no_client_cert(tool, port, certs):
    pos = log_size()
    res = coap(tool, port, ".well-known/core", cert=None,
               timeout=NEGATIVE_TIMEOUT)
    check(not handshake_ok(res),
          "a client with no certificate was served: fail_if_no_peer_cert is "
          "not enforced")
    # Also pin that this is a handshake failure, not an admission refusal: no
    # session was ever admitted, so the CN check never ran.
    check("unknown_principal" not in log_since(pos),
          "a certificate-less client reached admission: the handshake should "
          "have failed first")
    return {"client": "libcoap coap-client", "third_party": True,
            "evidence": "no client certificate + fail_if_no_peer_cert=true -> "
                        "the handshake never completes (no admitted session, "
                        "no CoAP response)"}


def case_mtls_wrong_ca(tool, port, certs):
    pos = log_size()
    res = coap(tool, port, ".well-known/core",
               cert=certs["clients"]["rogue"], timeout=NEGATIVE_TIMEOUT)
    check(not handshake_ok(res),
          "a certificate from a different CA was accepted: the chain is not "
          "verified against cacertfile")
    check("unknown_principal" not in log_since(pos),
          "a certificate from an untrusted CA reached admission: the chain is "
          "not being verified")
    return {"client": "libcoap coap-client", "third_party": True,
            "evidence": "certificate signed by an unrelated CA -> the DTLS "
                        "handshake fails before admission (no session, no "
                        "CoAP response)"}


def case_mtls_plaintext_rejected(tool, port, certs):
    try:
        res = subprocess.run(
            [str(tool), "-m", "get",
             f"coap://127.0.0.1:{port}/.well-known/core"],
            capture_output=True, text=True, timeout=NEGATIVE_TIMEOUT)
        answered = (res.returncode == 0
                    and "cannot send CoAP pdu" not in (res.stdout + res.stderr))
    except subprocess.TimeoutExpired:
        # Retransmitting CON with no answer is the expected silent drop.
        answered = False
    check(not answered,
          "a plain coap:// datagram to the DTLS port was answered: the "
          "listener is not actually DTLS-only")
    return {"client": "libcoap coap-client", "third_party": True,
            "evidence": "plain coap:// datagram to the DTLS port was dropped "
                        "(no response)"}


CASES = {
    "mtls-well-known": case_mtls_well_known,
    "mtls-put-get": case_mtls_put_get,
    "mtls-block2-large-read": case_mtls_block2_large_read,
    "mtls-unknown-cn": case_mtls_unknown_cn,
    "mtls-no-client-cert": case_mtls_no_client_cert,
    "mtls-wrong-ca": case_mtls_wrong_ca,
    "mtls-plaintext-rejected": case_mtls_plaintext_rejected,
}

NOT_COVERED = {
    "verify_none-encryption-only": "a different server posture (no client "
                                   "certificate requested), so it cannot run "
                                   "against this mTLS node; covered by "
                                   "coap_dtls_cert_SUITE with a byte-level "
                                   "client.",
    "acl-and-tenant": "ACL allow/deny and tenant isolation over certs are "
                      "covered by coap_dtls_cert_SUITE; this harness measures "
                      "the third-party handshake and request path.",
    "oscore": "not implemented (ADR-031 non-goal; a separate future spec).",
    "session-resumption": "DTLS session resumption is not a goal of S11-D; "
                          "every connection handshakes from scratch.",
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
    ap.add_argument("--keep-certs", action="store_true",
                    help="reuse the certificates a previous run left in "
                         "certs/ (errors when they are absent)")
    ap.add_argument("--build-tools", metavar="SRC",
                    help="build coap-client from a libcoap source tree into "
                         "_build/libcoap/bin")
    args = ap.parse_args(argv)

    tool = build_tool(args.build_tools) if args.build_tools else find_tool()
    version, pki_ok = tool_capabilities(tool)
    if not pki_ok:
        raise SystemExit(
            f"{tool} was built without DTLS/PKI support; rebuild libcoap with "
            f"-DENABLE_DTLS=ON (and a DTLS backend such as -DDTLS_BACKEND=openssl)")

    selected = list(CASES) if args.all or not args.case else args.case
    unknown = [c for c in selected if c not in CASES]
    if unknown:
        raise SystemExit(f"unknown case(s): {', '.join(unknown)}\n"
                         f"known: {', '.join(CASES)}")

    if not args.keep_data:
        shutil.rmtree(DATA, ignore_errors=True)
    RUN.mkdir(parents=True, exist_ok=True)
    certs = load_certs() if args.keep_certs else gen_certs()

    broker = start_broker(certs)
    report = {"client": version, "tool": str(tool),
              "build": "DTLS+PKI (client certificate)",
              "transport": "coaps (DTLS 1.2, cert/mTLS)",
              "server_posture": "tls.enabled=true, verify=verify_peer, "
                                "fail_if_no_peer_cert=true",
              "cases": {}, "not_covered": NOT_COVERED}
    failed = []
    try:
        port, cn = wait_ready(broker)
        report["port"] = port
        report["user"] = cn
        print(f"broker on udp 127.0.0.1:{port} (DTLS, mTLS), client {version}")
        for name in selected:
            started = time.time()
            try:
                result = CASES[name](tool, port, certs)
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
    print(f"\nall {len(report['cases'])} cases passed; "
          f"report: {RUN / 'report.json'}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
