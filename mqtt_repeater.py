#!/usr/bin/env python3
"""Simple MeshCore repeater over MQTT.

This mirrors the intent of MeshCore's simple repeater example, but at the MQTT layer:
- listen for message events from Node A and Node B
- forward those messages to the opposite node via MQTT command topics

Designed to work with two running bridge.py instances (one per serial node).
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import signal
import sys
import time
from dataclasses import dataclass
from typing import Any, Optional

import paho.mqtt.client as mqtt


@dataclass(frozen=True)
class Settings:
    mqtt_host: str
    mqtt_port: int
    mqtt_username: Optional[str]
    mqtt_password: Optional[str]
    mqtt_tls: bool
    mqtt_keepalive: int
    mqtt_qos: int
    topic_rx_template: str
    topic_tx_template: str
    repeater_node_a: str
    repeater_node_b: str
    forward_contact_messages: bool
    forward_channel_messages: bool
    fallback_contact_dst_a_to_b: Optional[str]
    fallback_contact_dst_b_to_a: Optional[str]
    default_channel: int
    dedupe_window_seconds: int
    log_level: str


class MqttMeshcoreRepeater:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.running = True
        self.recent_forwards: dict[str, float] = {}

        self.node_a_rx = self.settings.topic_rx_template.format(node_id=self.settings.repeater_node_a)
        self.node_b_rx = self.settings.topic_rx_template.format(node_id=self.settings.repeater_node_b)
        self.node_a_tx = self.settings.topic_tx_template.format(node_id=self.settings.repeater_node_a)
        self.node_b_tx = self.settings.topic_tx_template.format(node_id=self.settings.repeater_node_b)

        self.client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"meshcore-repeater-{self.settings.repeater_node_a}-{self.settings.repeater_node_b}",
            clean_session=True,
        )
        if self.settings.mqtt_username:
            self.client.username_pw_set(self.settings.mqtt_username, self.settings.mqtt_password)
        if self.settings.mqtt_tls:
            self.client.tls_set()

        self.client.on_connect = self._on_connect
        self.client.on_disconnect = self._on_disconnect
        self.client.on_message = self._on_message

    def run(self) -> int:
        self.client.connect(self.settings.mqtt_host, self.settings.mqtt_port, self.settings.mqtt_keepalive)
        self.client.loop_start()

        signal.signal(signal.SIGINT, self._handle_signal)
        signal.signal(signal.SIGTERM, self._handle_signal)

        while self.running:
            time.sleep(0.2)

        self.client.loop_stop()
        self.client.disconnect()
        return 0

    def _on_connect(
        self,
        client: mqtt.Client,
        _userdata: object,
        _flags: dict,
        reason_code: mqtt.ReasonCode,
        _properties: object,
    ) -> None:
        if reason_code.value != 0:
            logging.error("MQTT connect failed: %s", reason_code)
            return

        client.subscribe(self.node_a_rx, qos=self.settings.mqtt_qos)
        client.subscribe(self.node_b_rx, qos=self.settings.mqtt_qos)
        logging.info("Repeater online. Listening on %s and %s", self.node_a_rx, self.node_b_rx)

    def _on_disconnect(
        self,
        _client: mqtt.Client,
        _userdata: object,
        _flags: dict,
        reason_code: mqtt.ReasonCode,
        _properties: object,
    ) -> None:
        if self.running:
            logging.warning("MQTT disconnected: %s", reason_code)

    def _on_message(self, _client: mqtt.Client, _userdata: object, msg: mqtt.MQTTMessage) -> None:
        source_topic = msg.topic
        if source_topic == self.node_a_rx:
            source_node = self.settings.repeater_node_a
            target_node = self.settings.repeater_node_b
            target_tx_topic = self.node_b_tx
        elif source_topic == self.node_b_rx:
            source_node = self.settings.repeater_node_b
            target_node = self.settings.repeater_node_a
            target_tx_topic = self.node_a_tx
        else:
            return

        try:
            envelope = json.loads(msg.payload.decode("utf-8", errors="replace"))
        except json.JSONDecodeError:
            logging.debug("Ignoring non-JSON payload on %s", source_topic)
            return

        if not isinstance(envelope, dict):
            return

        event_name = envelope.get("event")
        payload = envelope.get("payload")
        if not isinstance(event_name, str):
            return

        outbound_cmd = self._build_outbound_command(source_node, target_node, event_name, payload)
        if outbound_cmd is None:
            return

        dedupe_key = self._dedupe_key(target_node, outbound_cmd)
        if self._seen_recently(dedupe_key):
            logging.debug("Suppressed looped message (%s -> %s)", source_node, target_node)
            return

        encoded = json.dumps(outbound_cmd, separators=(",", ":"), ensure_ascii=True)
        result = self.client.publish(target_tx_topic, encoded, qos=self.settings.mqtt_qos)
        if result.rc == mqtt.MQTT_ERR_SUCCESS:
            self.recent_forwards[dedupe_key] = time.time()
            logging.info("Forwarded %s from %s -> %s", event_name, source_node, target_node)
            self._prune_old()
        else:
            logging.error("Publish failed (%s -> %s): rc=%s", source_node, target_node, result.rc)

    def _build_outbound_command(
        self,
        source_node: str,
        target_node: str,
        event_name: str,
        payload: Any,
    ) -> Optional[dict[str, Any]]:
        if not isinstance(payload, dict):
            return None

        if event_name == "contact_message" and self.settings.forward_contact_messages:
            text = self._extract_text(payload)
            if not text:
                return None

            dst = self._extract_destination(payload)
            if not dst:
                if source_node == self.settings.repeater_node_a:
                    dst = self.settings.fallback_contact_dst_a_to_b
                else:
                    dst = self.settings.fallback_contact_dst_b_to_a

            if not dst:
                logging.debug("No destination for contact message; skipping")
                return None

            return {
                "cmd": "send_msg",
                "dst": dst,
                "text": text,
            }

        if event_name == "channel_message" and self.settings.forward_channel_messages:
            text = self._extract_text(payload)
            if not text:
                return None

            channel = self._extract_channel(payload)
            if channel is None:
                channel = self.settings.default_channel

            return {
                "cmd": "send_chan_msg",
                "channel": channel,
                "text": text,
            }

        return None

    def _extract_text(self, payload: dict[str, Any]) -> Optional[str]:
        for key in ("text", "msg", "message", "body"):
            value = payload.get(key)
            if isinstance(value, str) and value:
                return value
        return None

    def _extract_destination(self, payload: dict[str, Any]) -> Optional[str]:
        for key in ("dst", "destination", "to"):
            value = payload.get(key)
            if isinstance(value, str) and value:
                return value
        return None

    def _extract_channel(self, payload: dict[str, Any]) -> Optional[int]:
        for key in ("channel", "channel_id", "chan"):
            value = payload.get(key)
            if isinstance(value, int):
                return value
        return None

    def _dedupe_key(self, target_node: str, outbound_cmd: dict[str, Any]) -> str:
        digest = hashlib.sha256(json.dumps(outbound_cmd, sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
        return f"{target_node}:{digest}"

    def _seen_recently(self, key: str) -> bool:
        seen_at = self.recent_forwards.get(key)
        if seen_at is None:
            return False
        return (time.time() - seen_at) < self.settings.dedupe_window_seconds

    def _prune_old(self) -> None:
        if not self.recent_forwards:
            return
        cutoff = time.time() - self.settings.dedupe_window_seconds
        stale = [key for key, ts in self.recent_forwards.items() if ts < cutoff]
        for key in stale:
            self.recent_forwards.pop(key, None)

    def _handle_signal(self, signum: int, _frame: object) -> None:
        logging.info("Signal %s received, shutting down", signum)
        self.running = False


def bool_env(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def load_settings() -> Settings:
    return Settings(
        mqtt_host=os.getenv("MQTT_HOST", "localhost"),
        mqtt_port=int(os.getenv("MQTT_PORT", "1883")),
        mqtt_username=os.getenv("MQTT_USERNAME") or None,
        mqtt_password=os.getenv("MQTT_PASSWORD") or None,
        mqtt_tls=bool_env("MQTT_TLS", False),
        mqtt_keepalive=int(os.getenv("MQTT_KEEPALIVE", "60")),
        mqtt_qos=int(os.getenv("MQTT_QOS", "1")),
        topic_rx_template=os.getenv("TOPIC_RX_TEMPLATE", "meshcore/{node_id}/rx"),
        topic_tx_template=os.getenv("TOPIC_TX_TEMPLATE", "meshcore/{node_id}/tx"),
        repeater_node_a=os.getenv("REPEATER_NODE_A", "node-a"),
        repeater_node_b=os.getenv("REPEATER_NODE_B", "node-b"),
        forward_contact_messages=bool_env("FORWARD_CONTACT_MESSAGES", True),
        forward_channel_messages=bool_env("FORWARD_CHANNEL_MESSAGES", True),
        fallback_contact_dst_a_to_b=os.getenv("FALLBACK_CONTACT_DST_A_TO_B") or None,
        fallback_contact_dst_b_to_a=os.getenv("FALLBACK_CONTACT_DST_B_TO_A") or None,
        default_channel=int(os.getenv("DEFAULT_CHANNEL", "0")),
        dedupe_window_seconds=int(os.getenv("DEDUPE_WINDOW_SECONDS", "45")),
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
    )


def main() -> int:
    settings = load_settings()
    logging.basicConfig(
        level=getattr(logging, settings.log_level, logging.INFO),
        format="%(asctime)s %(levelname)s %(message)s",
    )

    if settings.mqtt_qos not in (0, 1, 2):
        logging.error("MQTT_QOS must be 0, 1, or 2")
        return 2

    if settings.repeater_node_a == settings.repeater_node_b:
        logging.error("REPEATER_NODE_A and REPEATER_NODE_B must be different")
        return 2

    if settings.default_channel < 0:
        logging.error("DEFAULT_CHANNEL must be >= 0")
        return 2

    repeater = MqttMeshcoreRepeater(settings)
    return repeater.run()


if __name__ == "__main__":
    sys.exit(main())
