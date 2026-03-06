#!/usr/bin/env python3
"""MeshCore serial <-> MQTT bridge using the official meshcore Python API.

This service connects to one MeshCore companion node over serial and bridges:
- MeshCore incoming events -> MQTT RX topic
- MQTT command messages -> MeshCore commands

Run one process per serial-connected node.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import sys
from dataclasses import dataclass
from typing import Any, Optional

import paho.mqtt.client as mqtt
from meshcore import EventType, MeshCore


@dataclass(frozen=True)
class Settings:
    mqtt_host: str
    mqtt_port: int
    mqtt_username: Optional[str]
    mqtt_password: Optional[str]
    mqtt_tls: bool
    mqtt_keepalive: int
    mqtt_qos: int
    node_id: str
    topic_rx_template: str
    topic_tx_template: str
    serial_port: str
    serial_baud: int
    meshcore_debug: bool
    log_level: str


class MeshCoreMqttBridge:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.stop_event = asyncio.Event()
        self.meshcore: Optional[MeshCore] = None
        self.loop: Optional[asyncio.AbstractEventLoop] = None

        self.node_rx_topic = self.settings.topic_rx_template.format(node_id=self.settings.node_id)
        self.node_tx_topic = self.settings.topic_tx_template.format(node_id=self.settings.node_id)

        self.client = mqtt.Client(
            mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"meshcore-{self.settings.node_id}",
            clean_session=True,
        )
        if self.settings.mqtt_username:
            self.client.username_pw_set(self.settings.mqtt_username, self.settings.mqtt_password)
        if self.settings.mqtt_tls:
            self.client.tls_set()

        self.client.on_connect = self._on_mqtt_connect
        self.client.on_disconnect = self._on_mqtt_disconnect
        self.client.on_message = self._on_mqtt_message

    async def run(self) -> None:
        self.loop = asyncio.get_running_loop()

        self.client.connect(self.settings.mqtt_host, self.settings.mqtt_port, self.settings.mqtt_keepalive)
        self.client.loop_start()

        self.meshcore = await MeshCore.create_serial(
            self.settings.serial_port,
            self.settings.serial_baud,
            debug=self.settings.meshcore_debug,
        )

        # Start fetching queued/incoming messages automatically.
        await self.meshcore.start_auto_message_fetching()

        self.meshcore.subscribe(EventType.CONTACT_MSG_RECV, self._on_contact_message)
        self.meshcore.subscribe(EventType.CHANNEL_MSG_RECV, self._on_channel_message)
        self.meshcore.subscribe(EventType.ACK, self._on_ack)
        self.meshcore.subscribe(EventType.ERROR, self._on_meshcore_error)

        await self._refresh_contacts()
        await self._publish_event("bridge_status", {"status": "connected"})

        await self.stop_event.wait()

        await self._publish_event("bridge_status", {"status": "disconnecting"})
        if self.meshcore is not None:
            try:
                await self.meshcore.stop_auto_message_fetching()
            except Exception:
                pass
            await self.meshcore.disconnect()

        self.client.loop_stop()
        self.client.disconnect()

    def _on_mqtt_connect(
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

        client.subscribe(self.node_tx_topic, qos=self.settings.mqtt_qos)
        logging.info("Connected to MQTT. Subscribed to %s", self.node_tx_topic)

    def _on_mqtt_disconnect(
        self,
        _client: mqtt.Client,
        _userdata: object,
        _flags: dict,
        reason_code: mqtt.ReasonCode,
        _properties: object,
    ) -> None:
        if not self.stop_event.is_set():
            logging.warning("MQTT disconnected: %s", reason_code)

    def _on_mqtt_message(self, _client: mqtt.Client, _userdata: object, msg: mqtt.MQTTMessage) -> None:
        if msg.topic != self.node_tx_topic:
            return

        if self.loop is None:
            logging.error("Event loop not ready; dropping MQTT command")
            return

        payload = msg.payload.decode("utf-8", errors="replace")
        future = asyncio.run_coroutine_threadsafe(self._handle_mqtt_command(payload), self.loop)

        def _done(fut: asyncio.Future[Any]) -> None:
            exc = fut.exception()
            if exc:
                logging.error("MQTT command handling failed: %s", exc)

        future.add_done_callback(_done)

    async def _handle_mqtt_command(self, payload: str) -> None:
        try:
            cmd = json.loads(payload)
        except json.JSONDecodeError:
            await self._publish_event("command_result", {"ok": False, "error": "payload must be JSON"})
            return

        if not isinstance(cmd, dict):
            await self._publish_event("command_result", {"ok": False, "error": "command must be a JSON object"})
            return

        action = cmd.get("cmd")
        if not isinstance(action, str):
            await self._publish_event("command_result", {"ok": False, "error": "missing cmd"})
            return

        if self.meshcore is None:
            await self._publish_event("command_result", {"ok": False, "error": "meshcore not connected"})
            return

        try:
            if action == "refresh_contacts":
                await self._refresh_contacts()
                await self._publish_event("command_result", {"ok": True, "cmd": action})
                return

            if action == "send_msg":
                dst = self._resolve_destination(cmd.get("dst"))
                text = cmd.get("text")
                if dst is None or not isinstance(text, str):
                    raise ValueError("send_msg requires dst and text")
                result = await self.meshcore.commands.send_msg(dst, text)
                await self._publish_command_response(action, result)
                return

            if action == "send_cmd":
                dst = self._resolve_destination(cmd.get("dst"))
                text = cmd.get("text")
                if dst is None or not isinstance(text, str):
                    raise ValueError("send_cmd requires dst and text")
                result = await self.meshcore.commands.send_cmd(dst, text)
                await self._publish_command_response(action, result)
                return

            if action == "send_chan_msg":
                channel = cmd.get("channel")
                text = cmd.get("text")
                if not isinstance(channel, int) or not isinstance(text, str):
                    raise ValueError("send_chan_msg requires integer channel and text")
                result = await self.meshcore.commands.send_chan_msg(channel, text)
                await self._publish_command_response(action, result)
                return

            await self._publish_event("command_result", {"ok": False, "cmd": action, "error": "unsupported cmd"})
        except Exception as exc:
            await self._publish_event("command_result", {"ok": False, "cmd": action, "error": str(exc)})

    def _resolve_destination(self, dst: object) -> Optional[object]:
        """Resolve destination from a contact name or key-like string."""
        if not isinstance(dst, str) or self.meshcore is None:
            return None

        contact = self.meshcore.get_contact_by_name(dst)
        if contact:
            return contact

        contact = self.meshcore.get_contact_by_key_prefix(dst)
        if contact:
            return contact

        # meshcore command methods also accept full key strings.
        return dst

    async def _refresh_contacts(self) -> None:
        if self.meshcore is None:
            return
        result = await self.meshcore.commands.get_contacts()
        await self._publish_command_response("get_contacts", result)

    async def _on_contact_message(self, event: Any) -> None:
        await self._publish_event("contact_message", event.payload)

    async def _on_channel_message(self, event: Any) -> None:
        await self._publish_event("channel_message", event.payload)

    async def _on_ack(self, event: Any) -> None:
        await self._publish_event("ack", event.payload)

    async def _on_meshcore_error(self, event: Any) -> None:
        await self._publish_event("meshcore_error", event.payload)

    async def _publish_command_response(self, cmd: str, result: Any) -> None:
        payload: dict[str, Any] = {"cmd": cmd, "event_type": str(getattr(result, "type", "unknown"))}
        result_type = getattr(result, "type", None)
        payload["ok"] = result_type != EventType.ERROR
        payload["payload"] = self._to_jsonable(getattr(result, "payload", None))
        await self._publish_event("command_result", payload)

    async def _publish_event(self, event_name: str, payload: Any) -> None:
        envelope = {"event": event_name, "node_id": self.settings.node_id, "payload": self._to_jsonable(payload)}
        encoded = json.dumps(envelope, separators=(",", ":"), ensure_ascii=True)
        result = self.client.publish(self.node_rx_topic, encoded, qos=self.settings.mqtt_qos)
        if result.rc != mqtt.MQTT_ERR_SUCCESS:
            logging.error("MQTT publish failed rc=%s", result.rc)

    def _to_jsonable(self, value: Any) -> Any:
        if isinstance(value, bytes):
            return value.hex()
        if isinstance(value, dict):
            return {str(k): self._to_jsonable(v) for k, v in value.items()}
        if isinstance(value, list):
            return [self._to_jsonable(v) for v in value]
        if isinstance(value, tuple):
            return [self._to_jsonable(v) for v in value]
        return value

    def request_shutdown(self) -> None:
        self.stop_event.set()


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
        node_id=os.getenv("NODE_ID", "node-1"),
        topic_rx_template=os.getenv("TOPIC_RX_TEMPLATE", "meshcore/{node_id}/rx"),
        topic_tx_template=os.getenv("TOPIC_TX_TEMPLATE", "meshcore/{node_id}/tx"),
        serial_port=os.getenv("SERIAL_PORT", "/dev/ttyUSB0"),
        serial_baud=int(os.getenv("SERIAL_BAUD", "115200")),
        meshcore_debug=bool_env("MESHCORE_DEBUG", False),
        log_level=os.getenv("LOG_LEVEL", "INFO").upper(),
    )


async def async_main() -> int:
    settings = load_settings()

    logging.basicConfig(
        level=getattr(logging, settings.log_level, logging.INFO),
        format="%(asctime)s %(levelname)s %(message)s",
    )

    if settings.mqtt_qos not in (0, 1, 2):
        logging.error("MQTT_QOS must be 0, 1, or 2")
        return 2

    if not settings.node_id:
        logging.error("NODE_ID is required")
        return 2

    bridge = MeshCoreMqttBridge(settings)
    loop = asyncio.get_running_loop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, bridge.request_shutdown)

    await bridge.run()
    return 0


def main() -> int:
    return asyncio.run(async_main())


if __name__ == "__main__":
    sys.exit(main())
