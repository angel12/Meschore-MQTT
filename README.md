# MeshCore MQTT Bridge + Repeater
NOTICE: This is untested as of yet, fully vibe coded too so no promises that it won't break anything.
This project gives you a MeshCore-over-MQTT bridge that matches the `meshcore-cli` API stack, plus a simple MQTT repeater.

## Components

- `bridge.py`: serial MeshCore device <-> MQTT gateway (one process per physical node)
- `mqtt_repeater.py`: listens to two node RX topics and forwards messages to the opposite node TX topic

## Architecture

1. Run one `bridge.py` instance for Node A (`NODE_ID=node-a`, `SERIAL_PORT=<A port>`)
2. Run one `bridge.py` instance for Node B (`NODE_ID=node-b`, `SERIAL_PORT=<B port>`)
3. Run one `mqtt_repeater.py` with `REPEATER_NODE_A=node-a` and `REPEATER_NODE_B=node-b`

That creates a simple repeater over MQTT between two MeshCore nodes.

## Install

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## Run gateway instances (one per node)

```bash
cp .env.example .env.node-a
# edit .env.node-a: NODE_ID=node-a, SERIAL_PORT=...
set -a && source .env.node-a && set +a
python3 bridge.py
```

In another terminal:

```bash
cp .env.example .env.node-b
# edit .env.node-b: NODE_ID=node-b, SERIAL_PORT=...
set -a && source .env.node-b && set +a
python3 bridge.py
```

## Run repeater

```bash
cp .env.repeater.example .env.repeater
# edit .env.repeater (node names + any fallbacks)
set -a && source .env.repeater && set +a
python3 mqtt_repeater.py
```

## Repeater behavior

- For `contact_message` events: publishes `{"cmd":"send_msg",...}` to the opposite node's TX topic
- For `channel_message` events: publishes `{"cmd":"send_chan_msg",...}` to the opposite node's TX topic
- Uses short-window dedupe (`DEDUPE_WINDOW_SECONDS`) to reduce message ping-pong loops

## Notes

- MQTT topics default to `meshcore/{node_id}/rx` and `meshcore/{node_id}/tx`.
- If your contact event payload does not include destination, set fallback destinations:
  - `FALLBACK_CONTACT_DST_A_TO_B`
  - `FALLBACK_CONTACT_DST_B_TO_A`
- `bridge.py` command/event envelope format is unchanged from previous version.
