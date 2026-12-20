"""Restricted, read-only cloud snapshots for the HT520(A) water heater."""

from __future__ import annotations

import asyncio
import re
from typing import Any

from .api import RokiApiError, RokiAuthError, RokiClient, RokiError

FAULT_HISTORY = "ht520_fault_history"
_HISTORY_LIMIT = 10


def fault_history(data: dict[str, Any], guid: str) -> list[dict[str, Any]]:
    """Only return observations for the current appliance."""
    return data.get(FAULT_HISTORY, {}).get(guid, [])


def next_fault_history(
    events: list[dict[str, Any]], snapshot: dict[str, Any]
) -> list[dict[str, Any]]:
    """Keep transitions, newest first. Silence does not end a fault."""
    code = snapshot.get("fault_code")
    at = snapshot.get("last_reply")
    if (
        snapshot.get("heater_read") != "mqtt_ok"
        or type(code) is not int
        or not 0 <= code < 255
        or not at
    ):
        return events
    if events and "changed_at" not in events[0]:
        if events[0]["code"] == code:
            return events
        # The next observed code may be another fault. No repair is implied.
        previous = {**events[0], "changed_at": at, "next_code": code}
        events = [previous, *events[1:]]
    if code == 0:
        return events
    return [{"code": code, "reported_at": at}, *events[:_HISTORY_LIMIT - 1]]


def is_ht520(device: dict[str, Any]) -> bool:
    """Match the model field, never the user-supplied name or a GUID."""
    model = str(device.get("dt") or "").strip().upper()
    return bool(re.search(r"HT520A?(?![A-Z0-9])", model))


def _flag(value: Any) -> bool | None:
    if isinstance(value, bool):
        return value
    if type(value) is int and value in (0, 1):
        return bool(value)
    if isinstance(value, str):
        return {"0": False, "1": True, "true": True, "false": False}.get(
            value.strip().lower()
        )
    return None


def _temperature(value: Any) -> float | None:
    # No guessing scaled units, sentinel values or generic cooker fields.
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        number = float(value)
    except (ValueError, OverflowError):
        return None
    return number if 0 <= number <= 100 else None


def _readings(raw: dict[str, Any]) -> dict[str, Any]:
    """Experimental aliases. Only expose explicitly named water telemetry."""
    result = {}
    for key, aliases in (
        ("outlet_water_temperature", ("outletWaterTemperature", "outletWaterTemp")),
        ("inlet_water_temperature", ("inletWaterTemperature", "inletWaterTemp")),
        ("target_water_temperature", ("targetWaterTemperature", "setWaterTemp")),
    ):
        for alias in aliases:
            value = _temperature(raw.get(alias))
            if value is not None:
                result[key] = value
                break
    if (heating := _flag(raw.get("isHeating"))) is not None:
        result["water_heating"] = heating
    return result


def _failure(error: RokiError) -> str:
    """Never include exception messages, server bodies or device identifiers."""
    if isinstance(error, RokiApiError):
        if type(error.status) is int and 400 <= error.status <= 599:
            return f"http_{error.status}"
        if type(error.rc) is int and abs(error.rc) < 1_000_000_000:
            return f"rc_{error.rc}"
    if isinstance(error.__cause__, TimeoutError):
        return "timeout"
    if isinstance(error.__cause__, ValueError):
        return "invalid_response"
    if error.__cause__ is not None:
        return "connection_error"
    return "api_error"


async def read_heaters(
    client: RokiClient, ids: frozenset[str]
) -> dict[str, dict[str, Any]]:
    """Refresh the binding list once, independently of property/latest."""
    try:
        devices = await client.async_get_devices()
    except RokiAuthError:
        raise
    except RokiError as err:
        return {guid: {"heater_read": "list_" + _failure(err)} for guid in ids}
    rows = {str(d["guid"]): d for d in devices if is_ht520(d)}

    async def read_one(guid: str) -> dict[str, Any]:
        if guid not in rows:
            return {"heater_read": "not_listed"}
        row = rows[guid]
        online = _flag(row.get("isConnected"))
        state: dict[str, Any] = {"heater_online": online}
        if online is False:
            state["heater_read"] = "offline"
            return state
        # The device list may carry some fields even when the IoT endpoint
        # does not support this product. Do not retain the account response.
        readings = _readings(row)
        try:
            properties = await client.async_get_properties(guid)
        except RokiAuthError:
            raise
        except RokiError as err:
            state["heater_read"] = _failure(err)
        else:
            live = _readings(properties)
            readings.update(live)
            state["heater_read"] = (
                "ok" if live else "unmapped" if properties else "empty"
            )
        state.update(readings)
        return state

    targets = sorted(ids)
    snapshots = await asyncio.gather(*(read_one(guid) for guid in targets))
    return dict(zip(targets, snapshots, strict=True))
