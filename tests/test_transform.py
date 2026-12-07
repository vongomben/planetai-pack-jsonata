"""Offline test of the transform: python3 packs/jsonata/tests/test_transform.py

Needs jsonata-python (the pack's own pip line). Where it is not installed the test says so and passes, because
the wild-packs checks run with the standard library only.
"""
import json
import os
import sys
from pathlib import Path

try:
    import jsonata  # noqa: F401
except ImportError:
    print("skipped: jsonata-python is not installed")
    sys.exit(0)

os.environ["JSONATA_TOPIC"] = "demo/+/weather"
os.environ["JSONATA_HOST"] = ""
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import core  # noqa: E402

MSG = json.dumps({"device": "terrazzo", "time": "2026-11-27T18:00:00Z",
                  "data": {"temperature_c": 18.4, "rh": 61, "pressure_pa": 101320}}).encode()

assert core.matches("demo/terrazzo/weather")
assert not core.matches("demo/terrazzo/weather/extra")
assert not core.matches("other/terrazzo/weather")

# the tutorial's expression: rename, convert a unit, take the time from the message
os.environ["JSONATA_EXPR"] = ('{"sensor": device, "ts": time, "temp": data.temperature_c, '
                              '"humidity": data.rh, "pressure": $round(data.pressure_pa / 100, 1)}')
sensors, readings = core.transform("demo/terrazzo/weather", MSG)
assert [s["sensor_id"] for s in sensors] == ["jsonata-terrazzo"]
assert {(m, v) for _, _, m, v in readings} == {("temp", 18.4), ("humidity", 61.0), ("pressure", 1013.2)}
assert all(ts.isoformat() == "2026-11-27T18:00:00+00:00" for ts, *_ in readings)

# the sensor from the topic, a bare number as the payload
os.environ["JSONATA_EXPR"] = '{"sensor": $levels[1], $levels[2]: $number($)}'
sensors, readings = core.transform("demo/cucina/weather", b"21.5")
assert sensors[0]["sensor_id"] == "jsonata-cucina" and readings[0][2:] == ("weather", 21.5)

# a bad expression or an empty result stores nothing and says why
os.environ["JSONATA_EXPR"] = '{"temp": data.nothing_here}'
assert core.transform("demo/terrazzo/weather", MSG) is None and core.state["last_error"]
os.environ["JSONATA_EXPR"] = ""
assert core.transform("demo/terrazzo/weather", MSG) is None and "empty" in core.state["last_error"]

# a filter: returning nothing drops the message on purpose, counted as skipped and not as an error
os.environ["JSONATA_EXPR"] = 'confidence > 70 ? {"sensor": "camera-1", animal & "_confidence": confidence} : undefined'
core.state["last_error"] = None
before = core.state["skipped"]
assert core.transform("demo/camera-1/detections", b'{"animal": "tiger", "confidence": 65}') is None
assert core.state["skipped"] == before + 1 and core.state["last_error"] is None
sensors, readings = core.transform("demo/camera-1/detections", b'{"animal": "tiger", "confidence": 82}')
assert readings[0][1:] == ("jsonata-camera-1", "tiger_confidence", 82.0)

print("ok")
