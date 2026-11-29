"""JSONata over MQTT, on a second broker (JSONATA_HOST): what arrived since the last poll.

The node loads this file again on every poll, so the connection and the waiting messages live in core.py.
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



def fetch(hc):
    core.start()
    return core.drain()
