"""The jsonata pack's one shared module: the transform, the state /health shows, and the optional second broker.

hooks.py and adapter.py both load it through sys.modules, so there is one state and one broker thread however often
the node loads them (it loads adapter.py again on every poll).

Two ways in, one at a time:
  JSONATA_HOST blank  the topic is read on the node's own broker (MQTT_HOST); hooks.on_mqtt stores at once.
  JSONATA_HOST set    the pack keeps its own connection to that broker; messages wait in memory and adapter.fetch
                      hands them to the node at its next poll (POLL_SECONDS, five minutes by default), with the time
                      each one arrived.
"""
import json
import logging
import os
import re
import sys
import threading
from collections import deque
from datetime import datetime, timezone

sys.path.insert(0, "/app")
try:
    import settings  # the node's settings: what Set up saved, then .env
except Exception:  # noqa: BLE001 - outside the node (tests) there is only the environment
    settings = None

log = logging.getLogger("planetai.jsonata")
RESERVED = {"ts", "sensor", "indoor"}


def get(key: str) -> str:
    v = settings.get(key, "") if settings else os.getenv(key, "")
    return (v or "").strip()


TOPIC = get("JSONATA_TOPIC")
HOST = get("JSONATA_HOST")
state: dict = {"topic": TOPIC, "broker": HOST or "the node's own", "connected": None if HOST else "n/a",
               "messages": 0, "stored": 0, "skipped": 0, "waiting": 0, "last_topic": None, "last_message": None,
               "last_result": None, "last_error": None}
_compiled: dict = {}
_buffer: deque = deque(maxlen=5000)
_lock = threading.Lock()
_client: list = []


def matches(topic: str) -> bool:
    """MQTT wildcard match: + is one level, # is the rest."""
    if not TOPIC:
        return False
    pat, got = TOPIC.split("/"), topic.split("/")
    for i, p in enumerate(pat):
        if p == "#":
            return True
        if i >= len(got) or (p != "+" and p != got[i]):
            return False
    return len(pat) == len(got)


def _expr(text: str):
    if text not in _compiled:
        import jsonata
        _compiled.clear()
        _compiled[text] = jsonata.Jsonata(text)
    return _compiled[text]


def _slug(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", s.lower()).strip("-")[:40] or "feed"


def _ts(v) -> datetime:
    if not v:
        return datetime.now(timezone.utc)
    t = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def transform(topic: str, payload: bytes):
    """One message -> (sensors, readings), or None when nothing can be stored. Why is kept in `state`."""
    state.update(messages=state["messages"] + 1, last_topic=topic,
                 last_message=bytes(payload)[:500].decode("utf-8", "replace"), last_result=None, last_error=None)
    text = get("JSONATA_EXPR")
    if not text:
        state["last_error"] = "JSONATA_EXPR is empty"
        return None
    try:
        raw = bytes(payload).decode("utf-8", "replace")
        try:
            data = json.loads(raw)
        except ValueError:
            data = raw.strip()              # not JSON: the expression gets the text, and $number($) reads a bare value
        expr = _expr(text)
        expr.assign("topic", topic)                 # $topic      "casa/cucina/temp"
        expr.assign("levels", topic.split("/"))     # $levels[1]  "cucina"
        out = expr.evaluate(data)
        if out is None or out == []:
            # nothing returned on purpose, e.g. `confidence > 70 ? {...} : undefined`: a filter, not an error
            state["skipped"] += 1
            state["last_result"] = None
            return None
        state["last_result"] = json.dumps(out, default=str)[:500]
        sensors, readings = {}, []
        for row in (out if isinstance(out, list) else [out]):
            if not isinstance(row, dict):
                raise ValueError("the expression must return an object of metric: number")
            sid = "jsonata-" + _slug(str(row.get("sensor") or get("JSONATA_SENSOR") or topic))
            ts = _ts(row.get("ts"))
            for metric, value in row.items():
                if metric in RESERVED or value is None or isinstance(value, bool):
                    continue
                readings.append((ts, sid, _slug(metric).replace("-", "_"), float(value)))
            sensors[sid] = {"sensor_id": sid, "source": "jsonata", "name": sid[8:], "lat": None, "lon": None,
                            "indoor": bool(row.get("indoor", False)), "local": True, "kind": "sensor",
                            "scale": "community", "cadence": None, "meta": {"topic": topic}}
        if not readings:
            state["last_error"] = "the expression returned no number"
            return None
        state["stored"] += len(readings)
        return list(sensors.values()), readings
    except Exception as e:  # noqa: BLE001 - a feed nobody here controls must never stop the node
        state["last_error"] = f"{type(e).__name__}: {e}"[:300]
        return None


# ---------------------------------------------------------------- the optional second broker
def start() -> None:
    """Open the pack's own connection, once. Does nothing without JSONATA_HOST and JSONATA_TOPIC."""
    if not (HOST and TOPIC):
        return
    with _lock:
        if _client:
            return
        import paho.mqtt.client as mqtt
        tls = get("JSONATA_TLS") == "1"
        port = int(get("JSONATA_PORT") or (8883 if tls else 1883))
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"planetai-jsonata-{os.getenv('NODE_NAME', 'node')}")
        if get("JSONATA_USER"):
            c.username_pw_set(get("JSONATA_USER"), get("JSONATA_PASS"))
        if tls:
            c.tls_set()

        def on_connect(c, u, flags, rc, props=None):
            ok = not getattr(rc, "is_failure", False)
            state["connected"] = bool(ok)
            if ok:
                c.subscribe(TOPIC, 0)
                log.info("jsonata: connected to %s:%s, subscribed %s", HOST, port, TOPIC)
            else:
                state["last_error"] = f"broker refused the connection: {rc}"

        def on_disconnect(c, u, flags, rc, props=None):
            state["connected"] = False

        def on_message(c, u, msg):
            got = transform(msg.topic, msg.payload)
            if got:
                _buffer.append(got)
                state["waiting"] = len(_buffer)

        c.on_connect, c.on_disconnect, c.on_message = on_connect, on_disconnect, on_message
        c.reconnect_delay_set(5, 120)
        c.connect_async(HOST, port, keepalive=60)
        c.loop_start()                      # paho reconnects by itself from here on
        _client.append(c)
        state["connected"] = False


def drain():
    """Everything received on the second broker since the last poll, as one (sensors, readings)."""
    sensors, readings = {}, []
    while _buffer:
        ss, rr = _buffer.popleft()
        sensors.update({s["sensor_id"]: s for s in ss})
        readings += rr
    state["waiting"] = 0
    return list(sensors.values()), readings
