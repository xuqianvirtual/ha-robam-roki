"""Opt-in, single-heater status queries. No actuator or raw-command API."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from .api import RokiClient, RokiError
from .heater_probe import eligible
from .mqtt import GUID_LENGTH, HeaterMqttClient, RokiMqttError, topic_for

INTERVAL = 30
TIMEOUT = 10
Snapshot = dict[str, Any]
_STATES = {0: "off", 1: "standby", 2: "heating"}
_RECIRCULATION = {0: "off", 1: "immediate", 2: "scheduled"}
_REQUIRED = {1, 4, 5}
_OPTIONAL = {3, 7, 8, 9, 10, 13, 15, 17, 88}


def valid_id(value: Any) -> bool:
    return (
        isinstance(value, str) and len(value) == GUID_LENGTH
        and value.isascii() and value.isalnum()
    )


def target(devices: list[dict[str, Any]]) -> str | None:
    if eligible(devices) and valid_id(guid := devices[0].get("guid")):
        return guid
    return None


def decode(guid: str, payload: bytes) -> Snapshot | None:
    """191 replies have a count followed by byte-key, length, value tuples."""
    if not valid_id(guid) or not payload.startswith(guid.encode("ascii") + bytes([191])):
        return None
    body = payload[GUID_LENGTH + 1:]
    if not body:
        return None
    fields: dict[int, int] = {}
    seen: set[int] = set()
    offset = 1
    for _ in range(body[0]):
        if offset + 2 > len(body):
            return None
        key, size = body[offset:offset + 2]
        offset += 2
        if offset + size > len(body):
            return None
        if key in _REQUIRED or key in _OPTIONAL:
            if key in seen or (key in _REQUIRED and size != 1):
                return None
            seen.add(key)
            # Optional fields vary with firmware. Never truncate a multi-byte
            # value, carry it forward or substitute zero for a missing field.
            if size == 1 and body[offset] != 255:
                fields[key] = body[offset]
        offset += size
    if offset != len(body) or fields.get(1) not in _STATES:
        return None
    if fields.get(4, 255) > 100 or fields.get(5, 255) > 100:
        return None
    snapshot: Snapshot = {
        "heater_read": "mqtt_ok",
        "heater_online": True,
        "heater_state": _STATES[fields[1]],
        "water_heating": fields[1] == 2,
        "outlet_water_temperature": fields[4],
        "target_water_temperature": fields[5],
    }
    if fields.get(17, 255) <= 100:
        snapshot["inlet_water_temperature"] = fields[17]
    if 15 in fields:
        snapshot["fault_code"] = fields[15]
    if 3 in fields:
        snapshot["heater_work_mode_code"] = fields[3]
    if fields.get(10) in _RECIRCULATION:
        snapshot["heater_recirculation"] = _RECIRCULATION[fields[10]]
    if fields.get(13) in (0, 1):
        snapshot["heater_boost_enabled"] = bool(fields[13])
    if 8 in fields:
        # A flow indication cannot distinguish a tap from recirculation.
        snapshot["heater_flow_signal"] = "nonzero" if fields[8] else "zero"
        snapshot["flow_raw"] = fields[8]
        for key, name in ((7, "amount_raw"), (9, "duration_raw")):
            if key in fields:
                snapshot[name] = fields[key]
    if 88 in fields:
        # Device telemetry is not proof of this HA user's authority.
        snapshot["app_permission_hint"] = (
            "restricted" if fields[88] < 2 else "unverified"
        )
    return snapshot


class _StatusClient(HeaterMqttClient):
    """A dedicated session bound to one heater and one immutable read operation."""

    def __init__(self, app: str, guid: str) -> None:
        if not valid_id(app) or not valid_id(guid) or app == guid:
            raise ValueError("Invalid status route")
        super().__init__(app, ignore_retained=True)
        self.guid = guid
        self.inbox = topic_for(app)
        self.add_topics({self.inbox})

    async def _async_connect_once(self) -> None:
        await super()._async_connect_once()
        # Only a successful grant for our single QoS 0 subscription permits
        # a query. Discard anything queued before the grant.
        async with asyncio.timeout(5):
            while True:
                kind, body = await self._read_packet()
                if kind == 9:
                    if body != bytes((0, 1, 0)):
                        raise RokiMqttError("Heater subscription not granted")
                    return

    async def async_publish(self, topic: str, payload: bytes, timeout: float = 10.0) -> None:
        raise RokiMqttError("HT520 is read-only")

    async def request_status(self) -> None:
        if not self.connected:
            raise RokiMqttError("MQTT disconnected")
        await super().async_publish(
            topic_for(self.guid), self.app_guid.encode("ascii") + bytes((190, 0))
        )


async def observe(
    client: RokiClient, guid: str, report: Callable[[Snapshot], None]
) -> None:
    """Only accept fresh unicast replies inside a bounded request window."""
    if not valid_id(guid):
        return
    clock = asyncio.get_running_loop().time
    next_poll = 0.0
    samples = 0
    while True:
        mqtt = None
        try:
            async with asyncio.timeout(20):
                app = await client.async_get_app_guid()
            if client.app_guid_is_local or not valid_id(app) or app == guid:
                report({"heater_read": "mqtt_no_cloud_id"})
                return
            mqtt = _StatusClient(app, guid)
            await mqtt.async_start()
            await mqtt.async_wait_connected(20)
            while mqtt.connected:
                if clock() < next_poll:
                    with contextlib.suppress(TimeoutError):
                        async with asyncio.timeout_at(next_poll):
                            await mqtt.disconnected.wait()
                            break
                if not mqtt.connected:
                    break
                next_poll = clock() + INTERVAL
                snapshot = await _query(mqtt)
                if not mqtt.connected:
                    break
                if snapshot is None:
                    report({"heater_read": "mqtt_timeout"})
                else:
                    samples += 1
                    snapshot["samples"] = samples
                    snapshot["tls_version"] = mqtt.tls_version
                    snapshot["mqtt_port"] = mqtt.port
                    snapshot["last_reply"] = datetime.now(UTC).isoformat(timespec="seconds")
                    report(snapshot)
        except (OSError, EOFError, RokiError, RokiMqttError, ValueError, RuntimeError):
            pass
        finally:
            if mqtt is not None:
                with contextlib.suppress(TimeoutError):
                    async with asyncio.timeout(5):
                        await mqtt.async_stop()
        report({"heater_read": "mqtt_disconnected"})
        await asyncio.sleep(INTERVAL)


async def _query(mqtt: _StatusClient) -> Snapshot | None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + TIMEOUT
    reply: asyncio.Future[Snapshot] = loop.create_future()

    def receive(topic: str, payload: bytes) -> None:
        if topic == mqtt.inbox and mqtt.connected and not reply.done() and loop.time() < deadline:
            result = decode(mqtt.guid, payload)
            if result is not None:
                reply.set_result(result)

    mqtt.on_message = receive
    try:
        async with asyncio.timeout_at(deadline):
            await mqtt.request_status()
            return await reply
    except TimeoutError:
        return None
    finally:
        mqtt.on_message = None
