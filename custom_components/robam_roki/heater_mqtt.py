"""Single-heater TLS polling and serialized, opt-in manual actions."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from .api import RokiClient, RokiError
from .heater_control import ControlError, PanelIntent, Request, owner_id
from .heater_probe import eligible
from .mqtt import GUID_LENGTH, HEATER_TLS_PORT, HeaterMqttClient, RokiMqttError, topic_for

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


def decode(guid: str, payload: bytes, *, strict: bool = False) -> Snapshot | None:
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
            if strict and key in (8, 88) and (size != 1 or body[offset] == 255):
                return None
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
    """Dedicated session. Generic publish is never available to callers."""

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


class ManualSession:
    """Use the poller's connection and fresh reports. Never queue commands."""

    def __init__(self) -> None:
        self.lock = asyncio.Lock()
        self.mqtt: _StatusClient | None = None
        self.blocked = False
        self.next_write = 0.0
        self.samples = 0

    async def read(
        self, mqtt: _StatusClient, report: Callable[[Snapshot], None], *, strict: bool = False,
    ) -> Snapshot:
        result = await _query(mqtt, strict=strict)
        if not mqtt.connected or self.mqtt is not mqtt:
            return {}
        if result is None:
            report({"heater_read": "mqtt_timeout"})
            return {}
        if result.get("fault_code"):
            self.blocked = True
        self.samples += 1
        result.update(
            samples=self.samples, tls_version=mqtt.tls_version, mqtt_port=mqtt.port,
            last_reply=datetime.now(UTC).isoformat(timespec="seconds"),
        )
        report(result)
        return result

    async def run(
        self, client: RokiClient, guid: str, request: Request, *,
        execute: bool, confirmed: bool, enabled: Callable[[], bool],
        report: Callable[[Snapshot], None],
        intent: PanelIntent | None = None,
    ) -> Snapshot:
        mqtt = self.mqtt
        clock = asyncio.get_running_loop().time
        if self.lock.locked() or clock() < self.next_write:
            raise ControlError("正在查询或操作过于频繁，请稍后手动检查")
        if not mqtt or mqtt.guid != guid or not mqtt.connected or client.app_guid_is_local:
            raise ControlError("没有对应的在线账户连接")
        if mqtt.tls_version not in ("TLSv1.2", "TLSv1.3") or mqtt.port != HEATER_TLS_PORT:
            raise ControlError("需要通过验证的 TLS 连接")
        if execute and ((intent is None and not confirmed) or not enabled() or self.blocked):
            raise ControlError("手动控制未启用、已锁定或缺少现场确认")
        writer = mqtt._writer
        if writer is None or client.app_guid != mqtt.app_guid:
            raise ControlError("连接身份发生变化")
        async with self.lock:
            attempted = False
            verified = False
            try:
                async with asyncio.timeout(25):
                    rows = await client.async_get_devices()
                    uid = owner_id(rows, guid, client.user_id)
                    started = clock()
                    before = await self.read(mqtt, report, strict=True)
                    if intent is None:
                        request.check(before)
                    else:
                        request.check_panel(before)
                    if intent is not None and not intent.valid(guid, before):
                        raise ControlError("设备状态已变化或本次操作超时，请重新核对")
                    if (
                        self.mqtt is not mqtt or writer is not mqtt._writer or not mqtt.connected
                        or client.app_guid != mqtt.app_guid or client.app_guid_is_local
                        or str(uid) != str(client.user_id) or clock() - started > 4
                    ):
                        raise ControlError("连接变化或状态回复延迟")
                    if not execute or request.matches(before):
                        return {
                            "result": "preview" if not execute else "already_at_target",
                            "sent": False, "state": before["heater_state"],
                            "flow": before.get("heater_flow_signal", "unknown"),
                            "enabled": enabled() and not self.blocked,
                        }
                    if self.blocked or not enabled() or mqtt._write_lock.locked():
                        raise ControlError("控制已锁定或通道忙")
                    # No await between final checks and writer.write. MQTT QoS 0,
                    # retain=false. Never wait for a replacement session or retry.
                    topic = topic_for(guid).encode("ascii")
                    payload = mqtt.app_guid.encode("ascii") + request._body(uid)
                    body = len(topic).to_bytes(2, "big") + topic + payload
                    if len(body) >= 128:
                        raise ControlError("报文长度异常")
                    async with mqtt._write_lock:
                        if (
                            writer is not mqtt._writer or self.mqtt is not mqtt or not mqtt.connected
                            or not enabled() or self.blocked or clock() - started > 4
                            or (intent is not None and not intent.valid(guid, before))
                        ):
                            raise ControlError("发送前状态变化，已取消")
                        attempted = True
                        self.next_write = clock() + 10
                        writer.write(bytes((0x30, len(body))) + body)
                        await writer.drain()
                    for delay in (1, 2):
                        await asyncio.sleep(delay)
                        if self.mqtt is not mqtt or mqtt._writer is not writer or not mqtt.connected:
                            break
                        after = await self.read(mqtt, report, strict=True)
                        if self.mqtt is not mqtt or mqtt._writer is not writer or not after:
                            break
                        request.check(after)
                        if request.matches(after):
                            verified = True
                            return {"result": "observed_target", "sent": True, "state": after["heater_state"]}
                    raise ControlError("未确认目标状态")
            except (OSError, RokiError, RokiMqttError, RuntimeError, ControlError) as err:
                if attempted:
                    raise ControlError("已尝试发送，结果未确认。已锁定，请核对机身，勿重复发送") from None
                if isinstance(err, ControlError):
                    raise
                raise ControlError("预检失败，未发送控制指令") from None
            finally:
                if attempted and not verified:
                    self.blocked = True


async def observe(
    client: RokiClient, guid: str, report: Callable[[Snapshot], None],
    session: ManualSession | None = None,
) -> None:
    """Only accept fresh unicast replies inside a bounded request window."""
    if not valid_id(guid):
        return
    clock = asyncio.get_running_loop().time
    next_poll = 0.0
    session = session or ManualSession()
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
            session.mqtt = mqtt
            while mqtt.connected:
                if clock() < next_poll:
                    with contextlib.suppress(TimeoutError):
                        async with asyncio.timeout_at(next_poll):
                            await mqtt.disconnected.wait()
                            break
                if not mqtt.connected:
                    break
                next_poll = clock() + INTERVAL
                async with session.lock:
                    if mqtt.connected:
                        await session.read(mqtt, report)
        except (OSError, EOFError, RokiError, RokiMqttError, ValueError, RuntimeError):
            pass
        finally:
            session.mqtt = None
            if mqtt is not None:
                with contextlib.suppress(TimeoutError):
                    async with asyncio.timeout(5):
                        await mqtt.async_stop()
        report({"heater_read": "mqtt_disconnected"})
        await asyncio.sleep(INTERVAL)


async def _query(mqtt: _StatusClient, *, strict: bool = False) -> Snapshot | None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + TIMEOUT
    reply: asyncio.Future[Snapshot] = loop.create_future()

    def receive(topic: str, payload: bytes) -> None:
        if topic == mqtt.inbox and mqtt.connected and not reply.done() and loop.time() < deadline:
            result = decode(mqtt.guid, payload, strict=strict)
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
