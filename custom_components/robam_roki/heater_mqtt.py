"""Opt-in, single-heater status queries. No actuator or raw-command API."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from .api import RokiClient, RokiError
from .heater_probe import eligible
from .mqtt import GUID_LENGTH, RokiMqttClient, RokiMqttError, topic_for

INTERVAL = 30
TIMEOUT = 10
Snapshot = dict[str, Any]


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
    offset = 1
    for _ in range(body[0]):
        if offset + 2 > len(body):
            return None
        key, size = body[offset:offset + 2]
        offset += 2
        if offset + size > len(body):
            return None
        if key in (1, 4, 5, 15, 17):
            if size != 1 or key in fields:
                return None
            fields[key] = body[offset]
        offset += size
    if offset != len(body) or fields.get(1) not in (0, 1, 2):
        return None
    if fields.get(4, 255) > 100 or fields.get(5, 255) > 100:
        return None
    snapshot: Snapshot = {
        "heater_read": "mqtt_ok",
        "heater_online": True,
        "water_heating": fields[1] == 2,
        "outlet_water_temperature": fields[4],
        "target_water_temperature": fields[5],
    }
    if fields.get(17, 255) <= 100:
        snapshot["inlet_water_temperature"] = fields[17]
    if 15 in fields:
        snapshot["fault_code"] = fields[15]
    return snapshot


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
            inbox = topic_for(app)
            packet = app.encode("ascii") + bytes((190, 0))
            mqtt = RokiMqttClient(app, ignore_retained=True)
            mqtt.add_topics({inbox})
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
                snapshot = await _query(mqtt, guid, inbox, packet)
                if snapshot is None:
                    report({"heater_read": "mqtt_timeout"})
                else:
                    samples += 1
                    snapshot["samples"] = samples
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


async def _query(
    mqtt: RokiMqttClient, guid: str, inbox: str, packet: bytes
) -> Snapshot | None:
    reply: asyncio.Future[Snapshot] = asyncio.get_running_loop().create_future()

    def receive(topic: str, payload: bytes) -> None:
        if topic == inbox and not reply.done():
            result = decode(guid, payload)
            if result is not None:
                reply.set_result(result)

    mqtt.on_message = receive
    try:
        async with asyncio.timeout(TIMEOUT):
            await mqtt.async_publish(topic_for(guid), packet)
            return await reply
    except TimeoutError:
        return None
    finally:
        mqtt.on_message = None
