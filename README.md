# JSONata (MQTT)

Reads JSON messages from one MQTT topic and turns them into readings with a JSONata expression. The topic is on
the node's broker (`MQTT_HOST`) or, with `JSONATA_HOST` set, on a second broker the pack connects to itself. Written for feeds the household does not control: nothing sits between the feed and the node.

## Install

On a node at v0.83.0 or later, from the node's folder:

```
planetai packs add vongomben/planetai-pack-jsonata
planetai config set PACKS_ALLOW_CODE 1     # a wild pack's code runs only with it: read core.py first
planetai restart
```

## Settings (Set up > Packs, or .env)

- `JSONATA_TOPIC`: the topic, wildcards allowed. Read when the node starts: restart after changing it.
  On the node's own broker, not under `planetai/sensors/` or `msh/`: the node reads those itself.
- `JSONATA_EXPR`: one line. Returns an object of `metric: number`. `ts`, `sensor` and `indoor` are instructions.
- `JSONATA_SENSOR`: the sensor's id. Blank: taken from the topic.
- `JSONATA_HOST`, `JSONATA_PORT`, `JSONATA_TLS`, `JSONATA_USER`, `JSONATA_PASS`: the second broker. All blank: the
  node's own broker. Restart after changing them.

On the node's own broker a message is stored at once. On a second broker it waits in memory and is stored at the
node's next poll (`POLL_SECONDS`, five minutes by default) with the time it arrived; a restart loses what is waiting.

Example, for `{"main": {"temp": 21.5, "humidity": 40}}`: `{"temp": main.temp, "humidity": main.humidity}`

The topic is there too, as `$topic` and, split on `/`, as `$levels`. For a device that publishes a bare `21.5` on
`casa/cucina/temp`: `{"sensor": $levels[1], $levels[2]: $number($)}` stores `temp` for the sensor `cucina`.
A message that is not JSON reaches the expression as text.

To keep only some messages, return nothing for the others: `confidence > 70 ? {"tiger": confidence} : undefined`.
A message the expression drops is counted as `skipped` in `/health`, not as an error.

## Seeing what arrives

`GET /health` carries `jsonata`: the broker, whether the second one is connected, how many messages wait for the
next poll, the last message, what the expression returned, and the last error.

## What it does not know

- One topic and one expression, on one broker at a time.
- Units and meaning of a metric are whatever the expression's author says. Name metrics as the node does
  (`temp`, `humidity`, `pm25`) only when the value really is that quantity in that unit.
- Metrics are not declared in channels.yml, so none is private: do not use it for data that must stay in the house.
- No thresholds, no alerts.

## Licence

Apache-2.0, as the node.
