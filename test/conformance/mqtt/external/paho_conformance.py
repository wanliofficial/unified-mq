#!/usr/bin/env python3
"""External MQTT conformance driver built on the real Eclipse Paho client.

This is NOT the official `eclipse-paho/paho.mqtt.testing` interoperability
suite (that repository is not available in this offline environment). It is a
driver that uses the published ``paho-mqtt`` client library to exercise the
broker over a real TCP socket, so the server is driven by a third-party client
instead of the repository's own Erlang client.

Each ``--case`` is one contract the broker publishes in
``docs/protocol-compatibility.md`` / ``docs/protocol-conformance-validation.md``.
The process exits 0 only when every assertion in that case holds; on failure it
prints ``FAIL <case>: <reason>`` and exits 1.

Usage:
    paho_conformance.py --host 127.0.0.1 --port 18831 --case pubsub_qos1
    paho_conformance.py --host 127.0.0.1 --port 18831 --all

Requires ``paho-mqtt`` (tested with 2.1.0; also tolerates the 1.x API).
"""

from __future__ import annotations

import argparse
import queue
import sys
import threading
import time

import paho.mqtt.client as mqtt

TIMEOUT = 8.0
SILENCE = 0.7


class Fail(Exception):
    """An assertion in a conformance case did not hold."""


def require(condition, message):
    if not condition:
        raise Fail(message)


def _new_client(cid, protocol, clean=True):
    """Create a client on both paho 1.x and 2.x, preferring the 2.x API."""
    kwargs = {"client_id": cid, "protocol": protocol}
    if protocol == mqtt.MQTTv311:
        kwargs["clean_session"] = clean
    callback_api = getattr(mqtt, "CallbackAPIVersion", None)
    if callback_api is not None:
        return mqtt.Client(callback_api.VERSION2, **kwargs)
    return mqtt.Client(**kwargs)


def _session_present(flags):
    if isinstance(flags, dict):
        return bool(flags.get("session present", 0))
    return bool(getattr(flags, "session_present", 0))


def _rc_value(rc):
    """paho 2.x hands back ReasonCode objects; 1.x hands back ints."""
    value = getattr(rc, "value", rc)
    try:
        return int(value)
    except (TypeError, ValueError):
        return value


class Conn:
    """One paho client plus the events/messages a case waits on."""

    def __init__(self, cid, protocol=mqtt.MQTTv311, clean=True,
                 session_expiry=None, will=None):
        self.protocol = protocol
        self.connected = threading.Event()
        self.subacked = threading.Event()
        self.messages = queue.Queue()
        self.connack = None
        self.client = _new_client(cid, protocol, clean)
        if will is not None:
            topic, payload, qos = will
            self.client.will_set(topic, payload, qos=qos, retain=False)
        self.client.on_connect = self._on_connect
        self.client.on_subscribe = self._on_subscribe
        self.client.on_message = self._on_message
        self._connect_props = None
        if protocol == mqtt.MQTTv5 and session_expiry is not None:
            from paho.mqtt.packettypes import PacketTypes
            from paho.mqtt.properties import Properties
            props = Properties(PacketTypes.CONNECT)
            props.SessionExpiryInterval = session_expiry
            self._connect_props = props

    # paho 1.x and 2.x callbacks differ only in trailing arguments.
    def _on_connect(self, _client, _userdata, flags, rc, *_rest):
        self.connack = (_rc_value(rc), flags)
        self.connected.set()

    def _on_subscribe(self, _client, _userdata, _mid, *rest):
        codes = rest[0] if rest else ()
        if isinstance(codes, (list, tuple)):
            for code in codes:
                require(_rc_value(code) != 0x80,
                        "SUBACK refused the subscription (0x80)")
        self.subacked.set()

    def _on_message(self, _client, _userdata, message):
        self.messages.put(message)

    def connect(self, host, port, clean_start=True):
        self.connected.clear()
        self.connack = None
        if self.protocol == mqtt.MQTTv5:
            self.client.connect(host, port, keepalive=30,
                                clean_start=clean_start,
                                properties=self._connect_props)
        else:
            self.client.connect(host, port, keepalive=30)
        self.client.loop_start()
        require(self.connected.wait(TIMEOUT), "no CONNACK before timeout")
        return self.connack

    def subscribe(self, topic, qos=1):
        self.subacked.clear()
        rc, _mid = self.client.subscribe(topic, qos)
        require(rc == mqtt.MQTT_ERR_SUCCESS, f"subscribe failed rc={rc}")
        require(self.subacked.wait(TIMEOUT), f"no SUBACK for {topic!r}")

    def publish(self, topic, payload, qos=0, retain=False, user_props=None):
        props = None
        if user_props is not None:
            from paho.mqtt.packettypes import PacketTypes
            from paho.mqtt.properties import Properties
            props = Properties(PacketTypes.PUBLISH)
            props.UserProperty = user_props
        info = self.client.publish(topic, payload, qos=qos, retain=retain,
                                   properties=props)
        try:
            info.wait_for_publish(timeout=TIMEOUT)
        except (RuntimeError, ValueError) as err:
            raise Fail(f"publish not acknowledged: {err}") from err

    def expect(self, timeout=TIMEOUT):
        try:
            return self.messages.get(timeout=timeout)
        except queue.Empty:
            raise Fail("expected a message, got none before timeout") from None

    def expect_silence(self, seconds=SILENCE):
        try:
            message = self.messages.get(timeout=seconds)
        except queue.Empty:
            return
        raise Fail("expected silence, got payload "
                   f"{message.payload!r} on {message.topic!r}")

    def close(self):
        try:
            self.client.disconnect()
        finally:
            self.client.loop_stop()

    def kill(self):
        """Close the TCP socket without DISCONNECT, so a Will must fire."""
        self.client.loop_stop()
        sock = self.client.socket()
        if sock is not None:
            sock.close()


# --------------------------------------------------------------------------
# Cases. Each takes (host, port) and raises Fail on a broken contract.
# --------------------------------------------------------------------------

def connect_v311(host, port):
    conn = Conn("ext-connect-311", mqtt.MQTTv311)
    rc, flags = conn.connect(host, port)
    require(rc == 0, f"CONNACK rc={rc}, expected 0")
    require(not _session_present(flags),
            "a fresh 3.1.1 session reported session_present=1")
    conn.close()


def connect_v5(host, port):
    conn = Conn("ext-connect-5", mqtt.MQTTv5)
    rc, flags = conn.connect(host, port)
    require(rc == 0, f"v5 CONNACK rc={rc}, expected 0")
    require(not _session_present(flags),
            "a fresh v5 session reported session_present=1")
    conn.close()


def _pubsub(host, port, qos):
    topic = f"ct/ext/pubsub/q{qos}"
    sub = Conn(f"ext-sub-q{qos}", mqtt.MQTTv311)
    sub.connect(host, port)
    sub.subscribe(topic, qos)
    pub = Conn(f"ext-pub-q{qos}", mqtt.MQTTv311)
    pub.connect(host, port)
    payload = f"qos{qos}-payload".encode()
    pub.publish(topic, payload, qos=qos)

    message = sub.expect()
    require(message.payload == payload, "payload changed in flight")
    require(message.qos == qos, f"delivered qos={message.qos}, expected {qos}")
    if qos == 2:
        sub.expect_silence()
    sub.close()
    pub.close()


def pubsub_qos0(host, port):
    _pubsub(host, port, 0)


def pubsub_qos1(host, port):
    _pubsub(host, port, 1)


def pubsub_qos2(host, port):
    _pubsub(host, port, 2)


def retain_roundtrip(host, port):
    topic = "ct/ext/retain/topic"
    first = Conn("ext-retain-first", mqtt.MQTTv311)
    first.connect(host, port)
    first.subscribe(topic, 1)

    pub = Conn("ext-retain-pub", mqtt.MQTTv311)
    pub.connect(host, port)
    pub.publish(topic, b"kept", qos=1, retain=True)
    require(first.expect().payload == b"kept", "live delivery lost the payload")

    late = Conn("ext-retain-late", mqtt.MQTTv311)
    late.connect(host, port)
    late.subscribe(topic, 1)
    retained = late.expect()
    require(retained.payload == b"kept", "retained payload mismatch")
    require(bool(retained.retain), "retained delivery did not set retain=1")

    # An empty retained publish clears the topic.
    pub.publish(topic, b"", qos=1, retain=True)
    after = Conn("ext-retain-after", mqtt.MQTTv311)
    after.connect(host, port)
    after.subscribe(topic, 1)
    after.expect_silence()

    for conn in (first, late, after, pub):
        conn.close()


def persistent_session_catch_up(host, port):
    topic = "ct/ext/persist/311"
    cid = "ext-persist-311"

    sub = Conn(cid, mqtt.MQTTv311, clean=False)
    sub.connect(host, port)
    sub.subscribe(topic, 1)
    sub.close()
    time.sleep(0.2)

    pub = Conn("ext-persist-pub", mqtt.MQTTv311)
    pub.connect(host, port)
    for index in range(3):
        pub.publish(topic, f"m{index}".encode(), qos=1)

    again = Conn(cid, mqtt.MQTTv311, clean=False)
    rc, flags = again.connect(host, port)
    require(rc == 0, f"reconnect CONNACK rc={rc}")
    require(_session_present(flags), "session_present=0 for a persistent session")
    got = [again.expect().payload for _ in range(3)]
    require(got == [b"m0", b"m1", b"m2"],
            f"offline catch-up out of order or lossy: {got!r}")

    again.close()
    pub.close()


def v5_persistent_session(host, port):
    topic = "ct/ext/persist/5"
    cid = "ext-persist-5"

    sub = Conn(cid, mqtt.MQTTv5, session_expiry=300)
    sub.connect(host, port, clean_start=False)
    sub.subscribe(topic, 1)
    sub.close()
    time.sleep(0.2)

    pub = Conn("ext-persist-v5-pub", mqtt.MQTTv5)
    pub.connect(host, port)
    pub.publish(topic, b"v5-queued", qos=1)

    again = Conn(cid, mqtt.MQTTv5, session_expiry=300)
    rc, flags = again.connect(host, port, clean_start=False)
    require(rc == 0, f"reconnect CONNACK rc={rc}")
    require(_session_present(flags), "v5 session_present=0 with expiry set")
    require(again.expect().payload == b"v5-queued", "v5 catch-up payload lost")

    again.close()
    pub.close()


def wildcards(host, port):
    sub = Conn("ext-wild-sub", mqtt.MQTTv311)
    sub.connect(host, port)
    sub.subscribe("ct/ext/wild/+/leaf", 1)
    sub.subscribe("ct/ext/wild/hash/#", 1)

    pub = Conn("ext-wild-pub", mqtt.MQTTv311)
    pub.connect(host, port)
    pub.publish("ct/ext/wild/a/leaf", b"plus", qos=1)
    pub.publish("ct/ext/wild/hash/a/b", b"hash", qos=1)

    payloads = sorted([sub.expect().payload, sub.expect().payload])
    require(payloads == [b"hash", b"plus"], f"wildcard delivery: {payloads!r}")

    sub.close()
    pub.close()


def will_on_ungraceful_disconnect(host, port):
    topic = "ct/ext/will/topic"
    observer = Conn("ext-will-observer", mqtt.MQTTv311)
    observer.connect(host, port)
    observer.subscribe(topic, 1)

    doomed = Conn("ext-will-doomed", mqtt.MQTTv311,
                  will=(topic, b"gone", 1))
    doomed.connect(host, port)
    time.sleep(0.2)
    doomed.kill()

    message = observer.expect(timeout=10)
    require(message.payload == b"gone",
            f"Will payload {message.payload!r}, expected b'gone'")

    observer.close()


def large_payload(host, port):
    topic = "ct/ext/large/topic"
    payload = bytes(range(256)) * 256  # 64 KiB
    sub = Conn("ext-large-sub", mqtt.MQTTv311)
    sub.connect(host, port)
    sub.subscribe(topic, 1)

    pub = Conn("ext-large-pub", mqtt.MQTTv311)
    pub.connect(host, port)
    pub.publish(topic, payload, qos=1)

    got = sub.expect(timeout=15).payload
    require(got == payload,
            f"large payload changed: {len(got)} bytes vs {len(payload)}")

    sub.close()
    pub.close()


def v5_user_properties(host, port):
    topic = "ct/ext/v5/userprops"
    user_props = [("trace", "abc"), ("k", "v")]
    sub = Conn("ext-v5-props-sub", mqtt.MQTTv5)
    sub.connect(host, port)
    sub.subscribe(topic, 1)

    pub = Conn("ext-v5-props-pub", mqtt.MQTTv5)
    pub.connect(host, port)
    pub.publish(topic, b"with-props", qos=1, user_props=user_props)

    message = sub.expect()
    require(message.payload == b"with-props", "v5 payload mismatch")
    delivered = getattr(message.properties, "UserProperty", None) or []
    require(list(delivered) == user_props,
            f"UserProperty round-trip mismatch: {delivered!r}")

    sub.close()
    pub.close()


def shared_subscription(host, port):
    topic = "ct/ext/shared/topic"
    group = f"$share/g1/{topic}"
    first = Conn("ext-shared-a", mqtt.MQTTv311)
    first.connect(host, port)
    first.subscribe(group, 1)
    second = Conn("ext-shared-b", mqtt.MQTTv311)
    second.connect(host, port)
    second.subscribe(group, 1)
    time.sleep(0.2)

    pub = Conn("ext-shared-pub", mqtt.MQTTv311)
    pub.connect(host, port)
    for index in range(4):
        pub.publish(topic, f"s{index}".encode(), qos=1)

    seen = []
    deadline = time.time() + TIMEOUT
    while len(seen) < 4 and time.time() < deadline:
        for conn in (first, second):
            try:
                seen.append(conn.messages.get(timeout=0.2).payload)
            except queue.Empty:
                pass
    require(sorted(seen) == [b"s0", b"s1", b"s2", b"s3"],
            f"shared group delivered {seen!r}, expected each message once")

    first.close()
    second.close()
    pub.close()


CASES = {
    "connect_v311": connect_v311,
    "connect_v5": connect_v5,
    "pubsub_qos0": pubsub_qos0,
    "pubsub_qos1": pubsub_qos1,
    "pubsub_qos2": pubsub_qos2,
    "retain_roundtrip": retain_roundtrip,
    "persistent_session_catch_up": persistent_session_catch_up,
    "v5_persistent_session": v5_persistent_session,
    "wildcards": wildcards,
    "will_on_ungraceful_disconnect": will_on_ungraceful_disconnect,
    "large_payload": large_payload,
    "v5_user_properties": v5_user_properties,
    "shared_subscription": shared_subscription,
}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--case", choices=sorted(CASES))
    parser.add_argument("--all", action="store_true")
    args = parser.parse_args(argv)

    if not args.all and not args.case:
        parser.error("either --case or --all is required")

    names = sorted(CASES) if args.all else [args.case]
    failed = 0
    for name in names:
        try:
            CASES[name](args.host, args.port)
        except Fail as err:
            failed += 1
            print(f"FAIL {name}: {err}")
        except Exception as err:  # noqa: BLE001 - report any driver error
            failed += 1
            print(f"FAIL {name}: unexpected {type(err).__name__}: {err}")
        else:
            print(f"PASS {name}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
