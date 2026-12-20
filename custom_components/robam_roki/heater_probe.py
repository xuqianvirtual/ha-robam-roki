"""Explicit, one-shot HT520 broadcast check. No writes to an appliance."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from pathlib import Path
from typing import Any

from .mqtt import GUID_LENGTH, HeaterMqttClient, RokiMqttError, topic_for

_LOGGER = logging.getLogger(__name__)
MARKER = ".robam-ht520-broadcast-once"
WINDOW_SECONDS = 90


def consume_request(path: Path) -> bool:
    """Consume a fresh, explicit local opt-in before making any connection."""
    try:
        if path.is_symlink() or not path.is_file():
            return False
        stat = path.stat()
        if stat.st_size > 64 or not 0 <= time.time() - stat.st_mtime <= 300:
            return False
        if path.read_bytes() != b"broadcast-only-90s":
            return False
        used = path.with_suffix(".used")
        if used.exists() or used.is_symlink():
            return False
        path.rename(used)
    except OSError:
        return False
    return True


def eligible(devices: list[dict[str, Any]]) -> bool:
    """Do not interfere with other MQTT clients or listen to a whole fleet."""
    if len(devices) != 1:
        return False
    device = devices[0]
    return (
        device.get("dt") in ("HT520", "HT520A")
        and device.get("dc") == "RRSQ"
        and str(device.get("deviceSource")) == "0"
    )


class BroadcastProbe(HeaterMqttClient):
    """Use the existing CONNECT/SUBSCRIBE transport once, without reconnect."""

    async def async_publish(self, *args: Any, **kwargs: Any) -> None:
        raise RokiMqttError("Broadcast probe is read-only")

    async def listen(self, guid: str) -> None:
        for value in (guid, self.app_guid):
            if not isinstance(value, str) or len(value) != GUID_LENGTH or not (
                value.isascii() and value.isalnum()
            ):
                _LOGGER.warning("HT520_PROBE skipped=invalid_identifier")
                return
        topic = topic_for(guid, broadcast=True)
        self._topics = {topic}
        source = guid.encode("ascii")
        frames = matched = 0
        shapes: dict[tuple[int, int], int] = {}

        def count(received: str, payload: bytes) -> None:
            nonlocal frames, matched
            if received != topic:
                return
            frames += 1
            if len(payload) <= GUID_LENGTH or not payload.startswith(source):
                return
            matched += 1
            shape = (payload[GUID_LENGTH], len(payload) - GUID_LENGTH - 1)
            if shape in shapes or len(shapes) < 8:
                shapes[shape] = shapes.get(shape, 0) + 1

        self.on_message = count
        phase = "connect"
        started = None
        result = "cancelled"
        try:
            async with asyncio.timeout(20):
                await self._async_connect_once()
                phase = "subscribe"
                while True:
                    packet, body = await self._read_packet()
                    if packet == 9:  # SUBACK, packet id 1, one QoS 0 grant.
                        if body != bytes((0, 1, 0)):
                            result = "subscription_not_granted"
                            return
                        break
                    if packet == 3:
                        self._dispatch_publish(body)
            phase = "listen"
            started = time.monotonic()
            _LOGGER.warning("HT520_PROBE subscribed=1 window_s=%d", WINDOW_SECONDS)
            self._ping_task = asyncio.create_task(self._async_ping())
            async with asyncio.timeout(WINDOW_SECONDS):
                await self._async_read_loop()
            result = "disconnected"
        except TimeoutError:
            result = "complete" if phase == "listen" else "timeout"
        except (OSError, EOFError, RokiMqttError, ValueError, RuntimeError) as err:
            result = type(err).__name__
        finally:
            self.on_message = None
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(5):
                    await self.async_stop()
            _LOGGER.warning(
                "HT520_PROBE phase=%s result=%s elapsed_s=%d closed=%d "
                "broadcasts=%d from_device=%d type_length_counts=%s",
                phase, result, int(time.monotonic() - started) if started else 0,
                int(self._writer is None), frames, matched, shapes,
            )
