"""JSONata over MQTT, on the node's own broker: the node hands every message on JSONATA_TOPIC to on_mqtt.

With JSONATA_HOST set the topic is read on that broker instead (core.py, adapter.py) and this file only reports.
"""
import importlib.util
import sys
from pathlib import Path


def _core():
    """core.py, loaded once per process and shared by hooks.py and adapter.py."""
    m = sys.modules.get("planetai_pack_jsonata_core")
    if m is None:
        spec = importlib.util.spec_from_file_location("planetai_pack_jsonata_core", Path(__file__).parent / "core.py")
        m = importlib.util.module_from_spec(spec)
        sys.modules["planetai_pack_jsonata_core"] = m
        spec.loader.exec_module(m)
    return m


core = _core()

MQTT_TOPICS = [(core.TOPIC, 0)] if (core.TOPIC and not core.HOST) else []
core.start()


def on_mqtt(topic: str, payload: bytes):
    if core.HOST or not core.matches(topic):
        return None
    return core.transform(topic, payload)


def status() -> dict:
    return {"jsonata": core.state} if core.TOPIC else {}
