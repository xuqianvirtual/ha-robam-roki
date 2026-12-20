"""Online-state decision tests for the coordinator, plus the countdown command.

The coordinator imports ``homeassistant.helpers.update_coordinator``, which is
not available outside a Home Assistant install, so the module is loaded with
those symbols stubbed.  What is under test is the *decision*: which transport
answers, what "unknown" means, and that losing our own socket is not reported
as the hood being offline -- and, for the countdown, that command 144 carries
the gear the hood is actually running on.
"""

from __future__ import annotations

import asyncio
import datetime
import importlib.util
import ssl
import sys
import time
import types
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest

COMPONENT = (
    Path(__file__).resolve().parents[1] / "custom_components" / "robam_roki"
)
PACKAGE = "roki_coordinator_pkg_test"

MQTT_GUID = "R8229000000000000"
REST_GUID = "R9700abcdef01234"


class _Stub:
    def __init__(self, name: str = "stub") -> None:
        self._name = name

    def __getattr__(self, item: str) -> Any:
        value = _Stub(f"{self._name}.{item}")
        setattr(self, item, value)
        return value

    def __call__(self, *args: Any, **kwargs: Any) -> Any:
        return _Stub(f"{self._name}()")


def _module(name: str) -> types.ModuleType:
    module = types.ModuleType(name)
    module.__path__ = []
    return module


def _ensure(name: str) -> types.ModuleType:
    """The module of that name, or a fresh empty one.

    Tests/conftest.py installs a wider Home Assistant stub tree at import
    time.  Creating a replacement here replaced that tree wholesale, which
    stripped names other test modules import later (ConfigEntryNotReady)
    and made a subset run fail depending on import order; filling in an
    existing module keeps both harnesses working.
    """
    module = sys.modules.get(name)
    if module is None:
        module = _module(name)
    return module


def _install_stubs() -> None:
    """Stub the Home Assistant symbols coordinator.py imports at module level."""
    ha = _ensure("homeassistant")
    config_entries = _ensure("homeassistant.config_entries")

    class ConfigEntry:
        pass

    config_entries.ConfigEntry = ConfigEntry
    ha.config_entries = config_entries

    core = _ensure("homeassistant.core")
    core.HomeAssistant = _Stub("HomeAssistant")
    ha.core = core

    exceptions = _ensure("homeassistant.exceptions")

    class ConfigEntryAuthFailed(Exception):
        pass

    # Keep the shared tree's exception classes alive: this stub replaces
    # ``homeassistant.exceptions`` wholesale, and later-collected modules
    # (test_select_gear) import HomeAssistantError from it.
    class HomeAssistantError(Exception):
        pass

    exceptions.ConfigEntryAuthFailed = ConfigEntryAuthFailed
    exceptions.HomeAssistantError = HomeAssistantError
    ha.exceptions = exceptions

    helpers = _ensure("homeassistant.helpers")
    update_coordinator = _ensure("homeassistant.helpers.update_coordinator")

    class DataUpdateCoordinator:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            self.data = None
            self.name = kwargs.get("name")
            self.update_interval = kwargs.get("update_interval")

        # The real base class is Generic[...]; the coordinator subscripts it.
        def __class_getitem__(cls, item: Any) -> type:
            return cls

        # The real one notifies listeners too; the integration only reads
        # ``self.data`` afterwards, so storing it is enough here.
        def async_set_updated_data(self, data: Any) -> None:
            self.data = data

    class UpdateFailed(Exception):
        pass

    update_coordinator.DataUpdateCoordinator = DataUpdateCoordinator
    update_coordinator.UpdateFailed = UpdateFailed
    helpers.update_coordinator = update_coordinator

    sys.modules.update(
        {
            "homeassistant": ha,
            "homeassistant.config_entries": config_entries,
            "homeassistant.core": core,
            "homeassistant.exceptions": exceptions,
            "homeassistant.helpers": helpers,
            "homeassistant.helpers.update_coordinator": update_coordinator,
        }
    )


def _load_package_module(name: str, relative: str) -> types.ModuleType:
    package = _module(PACKAGE)
    package.__path__ = [str(COMPONENT)]
    sys.modules[PACKAGE] = package
    path = COMPONENT / relative
    spec = importlib.util.spec_from_file_location(f"{PACKAGE}.{name}", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[f"{PACKAGE}.{name}"] = module
    spec.loader.exec_module(module)
    return module


_install_stubs()
api = _load_package_module("api", "api.py")
const = _load_package_module("const", "const.py")
mqtt = _load_package_module("mqtt", "mqtt.py")
coordinator_module = _load_package_module("coordinator", "coordinator.py")

RokiCoordinator = coordinator_module.RokiCoordinator

MQTT_DEVICE = {"guid": MQTT_GUID, "name": "油烟机8229", "dt": "R8229", "deviceSource": 0}
REST_DEVICE = {"guid": REST_GUID, "name": "油烟机9700", "dt": "R9700", "deviceSource": 1}


class _FakeClient:
    user_id = "1234567890"


class _RecordingMqtt:
    """Stands in for the broker session, recording published frames."""

    app_guid = "RKDRD000000000000"

    def __init__(self) -> None:
        self.published: list[bytes] = []

    async def async_publish(self, topic, payload):
        self.published.append(payload)

    async def async_stop(self):
        pass


class _FakeHass:
    """Records task creation so the startup contract can be asserted."""

    def __init__(self) -> None:
        self.background: list[str] = []
        self.foreground = 0

    def async_create_task(self, coro):
        self.foreground += 1
        coro.close()
        return types.SimpleNamespace(done=lambda: False)

    def async_create_background_task(self, coro, name, eager_start=True):
        self.background.append(name)
        coro.close()
        return types.SimpleNamespace(done=lambda: False)


def _make_coordinator(devices: list[dict[str, Any]], scan_interval: int = 30) -> Any:
    """Build a coordinator without running its __init__ side effects."""
    instance = object.__new__(RokiCoordinator)
    instance.entry = types.SimpleNamespace(options={}, data={}, entry_id="test")
    instance.client = _FakeClient()
    instance.devices = devices
    instance.update_interval = __import__("datetime").timedelta(seconds=scan_interval)
    instance._last_seen = {}
    instance._last_publish = {}
    instance._cloud_online = {}
    instance._mqtt_connected = False
    instance.hass = _FakeHass()
    instance.enable_sse = True
    instance._sse_task = None
    instance._mqtt_task = None
    instance._stopping = False
    instance._countdowns = {}
    instance._idle_strikes = 0
    return instance


# -- MQTT devices -------------------------------------------------------


def test_mqtt_hood_is_online_right_after_a_report():
    instance = _make_coordinator([MQTT_DEVICE])
    instance._mqtt_connected = True
    instance._last_seen[MQTT_GUID] = time.time()
    assert instance.online_state(MQTT_GUID) is True


def test_mqtt_hood_goes_offline_after_the_threshold():
    instance = _make_coordinator([MQTT_DEVICE])
    instance._mqtt_connected = True
    poll_interval = instance._mqtt_poll_interval
    # Just inside the window: still online.
    instance._last_seen[MQTT_GUID] = time.time() - (
        poll_interval * const.OFFLINE_AFTER_POLLS - 1
    )
    assert instance.online_state(MQTT_GUID) is True
    # Just outside: offline.
    instance._last_seen[MQTT_GUID] = time.time() - (
        poll_interval * const.OFFLINE_AFTER_POLLS + 1
    )
    assert instance.online_state(MQTT_GUID) is False


def test_mqtt_hood_that_never_reported_is_unknown():
    instance = _make_coordinator([MQTT_DEVICE])
    instance._mqtt_connected = True
    assert instance.online_state(MQTT_GUID) is None


def test_losing_our_own_socket_is_not_the_hood_going_offline():
    # The regression that matters: a dead broker connection must read as
    # "unknown", not as "the hood is offline".
    instance = _make_coordinator([MQTT_DEVICE])
    instance._mqtt_connected = False
    instance._last_seen[MQTT_GUID] = time.time() - 3600
    assert instance.online_state(MQTT_GUID) is None


def test_mqtt_poll_interval_does_not_follow_the_rest_interval():
    # For a legacy hood the poll is the only update path, so it stays at the
    # app's background cadence however slowly the REST safety net runs.
    instance = _make_coordinator([MQTT_DEVICE], scan_interval=30)
    assert instance._mqtt_poll_interval == const.MQTT_POLL_SECONDS
    instance.update_interval = __import__("datetime").timedelta(seconds=600)
    assert instance._mqtt_poll_interval == const.MQTT_POLL_SECONDS
    assert instance._mqtt_poll_interval >= 5.0


# -- REST/SSE devices ---------------------------------------------------


def test_rest_hood_uses_the_cloud_answer():
    instance = _make_coordinator([REST_DEVICE])
    instance._cloud_online[REST_GUID] = 1
    assert instance.online_state(REST_GUID) is True
    instance._cloud_online[REST_GUID] = 0
    assert instance.online_state(REST_GUID) is False


def test_rest_hood_is_unknown_before_the_first_answer():
    instance = _make_coordinator([REST_DEVICE])
    assert instance.online_state(REST_GUID) is None


def test_rest_hood_online_state_does_not_depend_on_the_socket():
    instance = _make_coordinator([REST_DEVICE])
    instance._mqtt_connected = False
    instance._cloud_online[REST_GUID] = 1
    assert instance.online_state(REST_GUID) is True


# -- diagnostics --------------------------------------------------------


def test_details_explain_the_mqtt_decision():
    instance = _make_coordinator([MQTT_DEVICE])
    instance._mqtt_connected = True
    instance._last_seen[MQTT_GUID] = time.time()
    details = instance.online_details(MQTT_GUID)
    assert details["通道"] == "mqtt"
    assert details["MQTT 已连接"] is True
    assert details["最近上报"] is not None
    assert str(const.OFFLINE_AFTER_POLLS) in details["判定"]


def test_details_explain_the_rest_decision():
    instance = _make_coordinator([REST_DEVICE])
    instance._cloud_online[REST_GUID] = 1
    details = instance.online_details(REST_GUID)
    assert details == {"通道": "rest", "云端状态码": 1}


def test_mixed_account_reports_each_device_on_its_own_channel():
    instance = _make_coordinator([MQTT_DEVICE, REST_DEVICE])
    instance._mqtt_connected = True
    instance._last_seen[MQTT_GUID] = time.time()
    instance._cloud_online[REST_GUID] = 0
    assert instance.online_state(MQTT_GUID) is True
    assert instance.online_state(REST_GUID) is False


# -- the countdown (command 144) -----------------------------------------


def _timing_coordinator(level: int = 6) -> Any:
    instance = _make_coordinator([MQTT_DEVICE])
    instance._mqtt = _RecordingMqtt()
    instance.data = {MQTT_GUID: {"workStatus": 1, "level": level}}
    return instance


def _frames(instance) -> list[bytes]:
    return instance._mqtt.published


def _decode_144(payload: bytes) -> tuple[int, int] | None:
    if len(payload) < 31 or payload[17] != mqtt.CMD_FAN_TIME:
        return None
    return payload[29], payload[30]


def test_the_countdown_carries_the_level_the_caller_passed():
    # The hood reports gear and countdown in separate frames, so a level read
    # back from coordinator data right after a gear change can be the previous
    # one.  An explicit level keeps command 144 from dragging the fan back.
    instance = _timing_coordinator(level=2)
    asyncio.run(instance.async_set_timing(MQTT_GUID, 30, level=6))
    frame = next(p for p in _frames(instance) if _decode_144(p))
    assert _decode_144(frame) == (6, 30)


def test_the_countdown_falls_back_to_the_reported_level():
    instance = _timing_coordinator(level=3)
    asyncio.run(instance.async_set_timing(MQTT_GUID, 15))
    frame = next(p for p in _frames(instance) if _decode_144(p))
    assert _decode_144(frame) == (3, 15)


def test_the_countdown_is_refused_while_the_hood_is_off():
    # Command 144 restarts the fan on the level it carries; with no level there
    # is nothing honest to send.
    instance = _timing_coordinator(level=0)
    with pytest.raises(coordinator_module.RokiApiError):
        asyncio.run(instance.async_set_timing(MQTT_GUID, 30, level=0))
    assert _frames(instance) == []


def test_the_countdown_clamps_to_the_app_range():
    instance = _timing_coordinator(level=2)
    asyncio.run(instance.async_set_timing(MQTT_GUID, 999))
    frame = next(p for p in _frames(instance) if _decode_144(p))
    assert _decode_144(frame) == (2, const.MAX_COUNTDOWN_MINUTES)


def test_the_countdown_rejects_a_value_the_byte_cannot_hold():
    # The coordinator clamps to the offered range; anything past the protocol's
    # own 255 must not be silently truncated by the encoder.
    instance = _timing_coordinator(level=2)
    with pytest.raises(ValueError):
        mqtt.encode_fan_command(
            instance._mqtt.app_guid, mqtt.CMD_FAN_TIME, level=2, minutes=300
        )


def test_the_countdown_polls_before_the_command():
    # AbsFan sends 130 before every command; the hood answers 131 and only then
    # accepts the 144.
    instance = _timing_coordinator(level=2)
    asyncio.run(instance.async_set_timing(MQTT_GUID, 10))
    commands = [p[17] for p in _frames(instance)]
    assert commands == [mqtt.CMD_FAN_POLL, mqtt.CMD_FAN_TIME]


def test_the_countdown_updates_the_optimistic_state():
    instance = _timing_coordinator(level=2)
    asyncio.run(instance.async_set_timing(MQTT_GUID, 45))
    assert instance.data[MQTT_GUID]["timing"] == 45


def test_the_countdown_is_refused_for_rest_devices():
    # The app calls set_air_fresh on IoT devices, which is not a countdown.
    instance = _make_coordinator([REST_DEVICE])
    instance._mqtt = _RecordingMqtt()
    with pytest.raises(coordinator_module.RokiApiError):
        asyncio.run(instance.async_set_timing(REST_GUID, 30))


# -- startup contract ----------------------------------------------------


def test_start_push_tracks_long_running_loops_as_background_tasks():
    # Regression: these loops never finish, so tracking them as regular tasks
    # made Home Assistant's bootstrap wait ~5 minutes for them on every start.
    instance = _make_coordinator([MQTT_DEVICE, REST_DEVICE])
    instance.async_start_push()
    assert "robam_roki sse" in instance.hass.background
    assert "robam_roki mqtt" in instance.hass.background
    assert instance.hass.foreground == 0


def test_start_push_is_idempotent():
    instance = _make_coordinator([MQTT_DEVICE, REST_DEVICE])
    instance.async_start_push()
    instance.async_start_push()
    assert instance.hass.background.count("robam_roki sse") == 1
    assert instance.hass.background.count("robam_roki mqtt") == 1


def test_coordinator_name_masks_the_account_phone():
    instance = RokiCoordinator(
        _FakeHass(),
        types.SimpleNamespace(title="13800000000"),
        _FakeClient(),
        [MQTT_DEVICE],
    )
    assert instance.name == "robam_roki 138****0000"
    assert "13800000000" not in instance.name


# -- polling scope -------------------------------------------------------


class _PollClient:
    """Records which devices the REST property endpoint is asked about."""

    user_id = "1234567890"
    # ``_persist_session`` compares these against the (empty) entry data.
    access_token = None
    token_type = None
    expires_at = None
    app_guid = None

    def __init__(self, properties: dict[str, dict[str, Any]] | None = None) -> None:
        self.properties = properties or {}
        self.polls: list[str] = []

    async def async_get_properties(self, guid: str) -> dict[str, Any]:
        self.polls.append(guid)
        return dict(self.properties.get(guid, {}))

    async def async_get_online_state(self, guids: list[str]) -> dict[str, int]:
        return dict.fromkeys(guids, 1)


def _poll_coordinator(
    devices: list[dict[str, Any]],
    data: dict[str, dict[str, Any]],
    *,
    enable_sse: bool = True,
) -> Any:
    instance = _make_coordinator(devices)
    instance.client = _PollClient({guid: dict(props) for guid, props in data.items()})
    instance.data = {guid: dict(props) for guid, props in data.items()}
    instance.enable_sse = enable_sse
    return instance


HEATER = {"guid": "heater", "dt": "RHT520A", "isConnected": True}

ht = coordinator_module.heater_mqtt
HT_ID = "HT520012345678901"
HT_DEVICE = {"dc": "RRSQ", "dt": "HT520", "deviceSource": 0, "guid": HT_ID}
HT_FRAME = HT_ID.encode() + bytes([
    191, 6, 1, 1, 2, 4, 1, 38, 5, 1, 39, 30, 2, 2, 4, 17, 1, 21, 15, 1, 0,
])


def test_ht_mqtt_opt_in_and_scope():
    instance = _poll_coordinator([HT_DEVICE], {})
    instance.async_start_push()
    assert not instance.hass.background
    instance.entry.options["heater_mqtt"] = True
    assert asyncio.run(instance._async_update_data()) == {HT_ID: {"heater_read": "mqtt_waiting"}}
    instance.async_start_push()
    instance.async_start_push()
    assert instance.hass.background == ["robam_roki HT520"]
    instance.enable_sse = False
    assert instance._heater_target() is None
    assert ht.target([HT_DEVICE, REST_DEVICE]) is None
    for change in ({"dc": "other"}, {"deviceSource": 1}, {"guid": "+" * 17}):
        assert ht.target([{**HT_DEVICE, **change}]) is None


def test_ht_manual_action_scope_and_persistent_disarm():
    instance = _poll_coordinator([HT_DEVICE], {})
    instance.entry.options.update(heater_mqtt=True, heater_manual=True)
    instance.async_start_push()
    updates = []

    def save(entry, **values):
        updates.append(values)
        for field, value in values.items():
            setattr(entry, field, value)

    instance.hass.config_entries = types.SimpleNamespace(async_update_entry=save)
    instance.async_set_updated_data = lambda values: setattr(instance, "data", values)
    action = ht.Request("turn_on")
    with pytest.raises(ht.ControlError):
        asyncio.run(instance.async_heater_action("other", action, execute=True, confirmed=True))
    instance._report_heater(HT_ID, {"heater_read": "mqtt_ok", "last_reply": "t1", "fault_code": 7})
    assert not instance.entry.options["heater_manual"]
    assert instance.entry.options["heater_mqtt"]
    instance._report_heater(HT_ID, {"heater_read": "mqtt_ok", "last_reply": "t2", "fault_code": 0})
    assert not instance.entry.options["heater_manual"]
    assert sum("options" in update for update in updates) == 1


@pytest.mark.parametrize("reason", ["timeout", "disconnect", "change", "shutdown", "off", "busy", "reuse"])
async def test_ht_panel_one_use_and_revocation(reason):
    snapshot = ht.decode(HT_ID, _ht_frame((3, 1), (10, 0), (13, 0), (15, 0), target=42))
    instance = _poll_coordinator([HT_DEVICE], {HT_ID: snapshot})
    instance.entry.options.update(heater_mqtt=True, heater_manual=True)
    instance.async_update_listeners = Mock()
    instance.async_set_updated_data = lambda values: setattr(instance, "data", values)
    instance.async_start_push()
    session = instance._heater_session
    session.mqtt = types.SimpleNamespace(connected=True)
    instance.async_heater_action = AsyncMock()
    request = ht.Request("turn_off")
    if reason in ("off", "busy"):
        if reason == "off":
            instance.entry.options["heater_manual"] = False
        else:
            session.next_write = asyncio.get_running_loop().time() + 5
        with pytest.raises(ht.ControlError):
            instance.confirm_heater_panel(HT_ID, "a")
        assert not instance.heater_panel_armed(HT_ID)
        return
    instance.confirm_heater_panel(HT_ID, "a")
    assert instance.heater_panel_armed(HT_ID)
    timer = instance._heater_timer
    with pytest.raises(ht.ControlError):
        await instance.async_panel_action(HT_ID, "b", request)
    instance.async_heater_action.assert_not_awaited()
    if reason == "timeout":
        assert 29 < timer.when() - asyncio.get_running_loop().time() <= 30
        instance._clear_heater_approval()
    elif reason == "disconnect":
        instance._report_heater(HT_ID, {"heater_read": "mqtt_disconnected"})
    elif reason == "change":
        instance._report_heater(HT_ID, {**snapshot, "target_water_temperature": 40})
    elif reason == "shutdown":
        instance._mqtt_task = None
        instance._mqtt = None
        await instance.async_stop_push()
    elif reason == "reuse":
        await asyncio.gather(
            instance.async_panel_action(HT_ID, "a", request),
            instance.async_panel_action(HT_ID, "a", request),
            return_exceptions=True,
        )
        instance.async_heater_action.assert_awaited_once()
        assert instance.async_heater_action.await_args.kwargs["approval"].user_id == "a"
    with pytest.raises(ht.ControlError):
        await instance.async_panel_action(HT_ID, "a", request)
    assert instance.async_heater_action.await_count == int(reason == "reuse")
    assert timer.cancelled() and not instance.heater_panel_armed(HT_ID)


def test_ht_mqtt_tlv():
    assert ht.decode(HT_ID, HT_FRAME) == {
        "heater_read": "mqtt_ok", "heater_online": True, "water_heating": True,
        "heater_state": "heating",
        "outlet_water_temperature": 38, "target_water_temperature": 39,
        "inlet_water_temperature": 21, "fault_code": 0,
    }
    off = HT_ID.encode() + bytes([191, 3, 1, 1, 1, 4, 1, 36, 5, 1, 39])
    assert ht.decode(HT_ID, off)["water_heating"] is False
    assert "fault_code" not in ht.decode(HT_ID, off)
    assert ht.decode(MQTT_GUID, HT_FRAME) is None
    for i in range(len(HT_FRAME)):
        assert ht.decode(HT_ID, HT_FRAME[:i]) is None
    for i, val in ((17, 190), (18, 4), (20, 0), (21, 9), (24, 255), (25, 4)):
        assert ht.decode(HT_ID, HT_FRAME[:i] + bytes([val]) + HT_FRAME[i+1:]) is None


def _ht_frame(*extra, state=1, target=37):
    pairs = [(1, state), (4, 34), (5, target), *extra]
    return HT_ID.encode() + bytes([191, len(pairs)]) + b"".join(
        bytes([key, 1, value]) for key, value in pairs
    )


@pytest.mark.parametrize("code,label", [(0, "off"), (1, "standby"), (2, "heating")])
def test_ht_state_and_optional_telemetry(code, label):
    frame = _ht_frame((3, 53), (7, 8), (8, 12), (9, 7), (10, code), (13, 0),
                      (88, 1), state=code)
    values = ht.decode(HT_ID, frame)
    assert values["heater_state"] == label
    assert values["water_heating"] == (code == 2)
    assert values["heater_work_mode_code"] == 53
    assert values["heater_recirculation"] == ("off", "immediate", "scheduled")[code]
    assert values["heater_boost_enabled"] is False
    assert values["heater_flow_signal"] == "nonzero"
    assert (values["amount_raw"], values["flow_raw"], values["duration_raw"]) == (8, 12, 7)
    assert values["app_permission_hint"] == "restricted"
    assert "control_allowed" not in values


def test_ht_signals_do_not_grant_control_or_imply_user_presence():
    values = ht.decode(HT_ID, _ht_frame((8, 0), (13, 1), (88, 3), state=2))
    assert values["heater_flow_signal"] == "zero"
    assert values["water_heating"] is True
    assert values["heater_boost_enabled"] is True
    assert values["app_permission_hint"] == "unverified"
    assert "control_allowed" not in values and "water_in_use" not in values
    base = ht.decode(HT_ID, _ht_frame())
    absent = _ht_frame((3, 255), (8, 255), (10, 99), (13, 2), (17, 200), (88, 255))
    assert ht.decode(HT_ID, absent) == base
    malformed = _ht_frame((8, 1))[:-2] + bytes([2, 1, 0])
    assert ht.decode(HT_ID, malformed) == base
    assert ht.decode(HT_ID, _ht_frame((10, 0), (10, 1))) is None
    assert ht.decode(HT_ID, _ht_frame((88, 1), (88, 3))) is None
    assert ht.decode(HT_ID, _ht_frame(state=3)) is None
    assert ht.decode(HT_ID, _ht_frame() + bytes([1])) is None


def test_ht_status_replay_without_writes():
    # Synthetic status replies only. Temperature changes need not change mode.
    for state, label, target, mode in (
        (0, "off", 38, 0), (1, "standby", 38, 0), (1, "standby", 39, 1),
        (2, "heating", 39, 1), (1, "standby", 38, 1), (0, "off", 38, 0),
    ):
        snapshot = ht.decode(HT_ID, _ht_frame((3, mode), state=state, target=target))
        assert snapshot["heater_state"] == label
        assert snapshot["water_heating"] is (state == 2)
        assert snapshot["heater_work_mode_code"] == mode
        assert snapshot["target_water_temperature"] == target


def test_ht_history_transitions_persist_and_skip_duplicate_writes(monkeypatch):
    saved = []
    key = coordinator_module.FAULT_HISTORY

    def save(entry, *, data):
        saved.append(data)
        entry.data = data

    def start(data):
        instance = _poll_coordinator([HT_DEVICE], {})
        instance.entry.options["heater_mqtt"] = True
        instance.entry.data = data
        instance.hass.config_entries = types.SimpleNamespace(async_update_entry=save)
        instance.async_set_updated_data = lambda values: setattr(instance, "data", values)
        instance.async_start_push()
        return instance

    def capture(client, guid, report, session):
        nonlocal publish
        publish = report
        return asyncio.sleep(0)

    def reply(code, at):
        snapshot = ht.decode(HT_ID, _ht_frame((15, code)))
        publish({**snapshot, "last_reply": at})

    publish = None
    monkeypatch.setattr(ht, "observe", capture)
    instance = start({"existing": True})
    reply(0, "t0")
    assert not saved
    reply(7, "t1")
    reply(7, "t2")
    publish({"heater_read": "mqtt_timeout"})
    assert instance.data[HT_ID] == {"heater_read": "mqtt_timeout"}
    reply(255, "t3")
    assert len(saved) == 1
    instance = start(saved[0])
    reply(7, "t4")
    reply(0, "t5")
    reply(0, "t6")
    assert instance.data[HT_ID]["fault_code"] == 0
    assert len(saved) == 2
    assert saved[0][key][HT_ID] == [{"code": 7, "reported_at": "t1"}]
    assert saved[1][key][HT_ID] == [
        {"code": 7, "reported_at": "t1", "next_code": 0, "changed_at": "t5"}
    ]
    reply(7, "t7")
    reply(8, "t8")
    assert saved[-1][key][HT_ID][1]["next_code"] == 8
    for code in range(9, 21):
        reply(code, str(code))
    assert saved[-1]["existing"] is True
    assert [e["code"] for e in saved[-1][key][HT_ID]] == list(range(20, 10, -1))


@pytest.mark.parametrize("snapshot", [
    ht.decode(HT_ID, _ht_frame((15, 7), state=1)),
    ht.decode(HT_ID, _ht_frame((15, 7), state=0)),
    ht.decode(HT_ID, _ht_frame((15, 0), state=0)),
    {}, {"heater_read": "mqtt_timeout"}, {"heater_read": "mqtt_disconnected"},
    {"heater_online": False}, {"heater_online": True, "fault_code": 5},
    ht.decode(HT_ID, _ht_frame((88, 1), (8, 1), state=2)),
    ht.decode(HT_ID, _ht_frame((88, 3), (8, 0), (15, 0), state=1)),
])
def test_ht_write_paths_stay_closed_even_with_controls_enabled(snapshot):
    duplicate = {**MQTT_DEVICE, "guid": HT_ID}
    instance = _poll_coordinator([HT_DEVICE, duplicate], {HT_ID: snapshot})
    instance.entry.options.update(allow_unverified_controls=True, heater_mqtt=True)
    instance._mqtt = _RecordingMqtt()
    assert not instance.mqtt_device_ids
    assert instance._heater_target() is None
    with pytest.raises(api.RokiApiError, match="read-only"):
        coordinator_module._DeviceTransport(instance, HT_ID)
    with pytest.raises(api.RokiApiError, match="read-only"):
        instance.learn_start(HT_ID)
    for capability in ("power", "temperature", "work_mode", "boost", "recirculation", "raw"):
        with pytest.raises(api.RokiApiError, match="read-only"):
            asyncio.run(instance.async_execute(HT_ID, capability))
    for call in (
        instance._async_mqtt_command(HT_ID, 0),
        instance._async_execute_command(HT_ID, "power"),
        instance.async_set_timing(HT_ID, 0),
        instance._async_write_level(HT_ID, 1),
    ):
        with pytest.raises(api.RokiApiError, match="read-only"):
            asyncio.run(call)
    asyncio.run(instance._async_mqtt_poll(instance._mqtt))
    assert instance._mqtt.published == []


def test_ht_mqtt_only_queries_and_expires(monkeypatch):
    app = _RecordingMqtt.app_guid
    sent = []
    stopped = []

    class Client:
        app_guid_is_local = False

        async def async_get_app_guid(self):
            return app

    class Broker(mqtt.RokiMqttClient):
        async def async_start(self):
            assert self._ignore_retained
            assert self._topics == {mqtt.topic_for(app)}
            self._connected.set()

        async def async_publish(self, topic, payload):
            sent.append((topic, payload))
            self.on_message(topic, HT_FRAME)
            self.on_message(mqtt.topic_for(app), HT_FRAME[:-1])
            if len(sent) < 3:
                self.on_message(mqtt.topic_for(app), HT_FRAME)

        async def async_stop(self):
            assert self.on_message is None
            stopped.append(True)

    monkeypatch.setattr(ht.HeaterMqttClient, "async_start", Broker.async_start)
    monkeypatch.setattr(ht.HeaterMqttClient, "async_publish", Broker.async_publish)
    monkeypatch.setattr(ht.HeaterMqttClient, "async_stop", Broker.async_stop)
    monkeypatch.setattr(ht, "INTERVAL", 0.02)
    monkeypatch.setattr(ht, "TIMEOUT", 0.01)

    async def run():
        queue = asyncio.Queue()
        task = asyncio.create_task(ht.observe(Client(), HT_ID, queue.put_nowait))
        try:
            for n in (1, 2):
                result = await asyncio.wait_for(queue.get(), 2)
                assert result["samples"] == n and result["last_reply"]
            assert await asyncio.wait_for(queue.get(), 2) == {"heater_read": "mqtt_timeout"}
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        client = Client()
        client.app_guid_is_local = True
        await ht.observe(client, HT_ID, queue.put_nowait)
        assert queue.get_nowait() == {"heater_read": "mqtt_no_cloud_id"}

    asyncio.run(run())
    assert sent == [(mqtt.topic_for(HT_ID), app.encode() + bytes([190, 0]))] * 3
    assert stopped == [True]


def test_ht_invalid_route_is_rejected_before_connect():
    app = _RecordingMqtt.app_guid
    for source, dest in ((app, app), (app, "#" * 17), ("bad", HT_ID), (app, "水" * 17)):
        with pytest.raises(ValueError, match="Invalid status route"):
            ht._StatusClient(source, dest)
    asyncio.run(ht.observe(None, "invalid", pytest.fail))


@pytest.mark.parametrize("failure", ["before_send", "during_send", "transport_error"])
def test_ht_lost_session_never_publishes_a_cached_reading(monkeypatch, failure):
    sent = []

    class Client:
        app_guid_is_local = False

        async def async_get_app_guid(self):
            return _RecordingMqtt.app_guid

    async def start(self):
        self._connected.set()

    async def publish(self, topic, body):
        sent.append(body)
        if failure == "transport_error":
            raise OSError("offline")
        self.on_message(self.inbox, HT_FRAME)
        self._connected.clear()

    async def run():
        queue = asyncio.Queue()
        task = asyncio.create_task(ht.observe(Client(), HT_ID, queue.put_nowait))
        try:
            assert await asyncio.wait_for(queue.get(), 2) == {"heater_read": "mqtt_disconnected"}
            assert queue.empty()
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    if failure == "before_send":
        # Socket drops between entering the poll loop and publishing.
        connected = iter([True, False])
        monkeypatch.setattr(ht._StatusClient, "connected", property(lambda _: next(connected)))
    monkeypatch.setattr(ht.HeaterMqttClient, "async_start", start)
    monkeypatch.setattr(ht.HeaterMqttClient, "async_publish", publish)
    asyncio.run(run())
    expected = _RecordingMqtt.app_guid.encode() + bytes([190, 0])
    assert sent == ([] if failure == "before_send" else [expected])


@pytest.mark.parametrize("failure", ["bad_cert", "no_tls", "refused", "ok"])
def test_ht_tls_required_before_connect_and_on_retry(monkeypatch, failure):
    calls, writes = [], []

    class Transport:
        def get_extra_info(self, key):
            assert key == "ssl_object"
            return None if failure == "no_tls" else self

        def version(self):
            return "TLSv1.3"

        def close(self):
            pass

        async def wait_closed(self):
            pass

        def write(self, frame):
            writes.append(frame[0] >> 4)

        async def drain(self):
            pass

    async def connect(host, port, **options):
        calls.append(port)
        assert host == options["server_hostname"] == "mqtt.myroki.com"
        context = options["ssl"]
        assert context.minimum_version >= ssl.TLSVersion.TLSv1_2
        assert context.check_hostname and context.verify_mode == ssl.CERT_REQUIRED
        if failure == "bad_cert":
            raise ssl.SSLCertVerificationError("untrusted")
        stream = asyncio.StreamReader()
        grant = 128 if failure == "refused" else 0
        stream.feed_data(bytes((32, 2, 0, 0, 144, 3, 0, 1, grant)))
        return stream, Transport()

    async def run():
        client = ht._StatusClient(_RecordingMqtt.app_guid, HT_ID)
        for _ in range(2):
            try:
                if failure == "ok":
                    await client._async_connect_once()
                    assert client.tls_version == "TLSv1.3" and client.port == 8883
                else:
                    with pytest.raises((ssl.SSLCertVerificationError, ht.RokiMqttError)):
                        await client._async_connect_once()
            finally:
                await client._async_close_writer()

    monkeypatch.setattr(asyncio, "open_connection", connect)
    monkeypatch.setattr(mqtt, "mqtt_credentials", lambda _: ("test", "fake", "unused"))
    asyncio.run(run())
    assert calls == [8883, 8883]
    assert writes == ([] if failure in ("bad_cert", "no_tls") else [1, 8, 1, 8])


def test_ht_loopback_wire_allows_only_one_status_request_per_poll(monkeypatch):
    """A local fake broker. Never connect to the vendor or use a real account."""
    app = _RecordingMqtt.app_guid
    monkeypatch.setattr(mqtt, "mqtt_credentials", lambda _: ("test", "fake", "unused"))
    writes = []
    subscriptions = []
    closed = asyncio.Event()

    def mqtt_string(value):
        return len(value).to_bytes(2, "big") + value.encode("ascii")

    async def broker(reader, writer):
        try:
            while True:
                header = (await reader.readexactly(1))[0]
                size, shift = 0, 0
                while True:
                    byte = (await reader.readexactly(1))[0]
                    size += (byte & 127) << shift
                    if byte < 128:
                        break
                    shift += 7
                body = await reader.readexactly(size)
                if header == 0x10:
                    writer.write(b"\x20\x02\x00\x00")
                elif header == 0x82:
                    subscriptions.append(body[2:])
                    writer.write(b"\x90\x03" + body[:2] + b"\x00")
                elif header >> 4 == 3:
                    writes.append((header, body))
                    if len(writes) == 1:
                        inbox = mqtt_string(mqtt.topic_for(app))
                        for flag, frame in (
                            (0x31, _ht_frame(state=0)),
                            (0x30, HT_FRAME[:-1]),
                            (0x30, _ht_frame((10, 2), (8, 12), state=2)),
                        ):
                            writer.write(bytes([flag, len(inbox + frame)]) + inbox + frame)
                await writer.drain()
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()
            closed.set()

    async def run():
        server = await asyncio.start_server(broker, "127.0.0.1", 0)
        async with server:
            client = ht._StatusClient(app, HT_ID)
            host, port = server.sockets[0].getsockname()[:2]
            assert host == "127.0.0.1"
            # The loopback broker tests MQTT framing only. TLS has dedicated tests.
            monkeypatch.setattr(client, "_open_connection", lambda: asyncio.open_connection(host, port))
            try:
                await client.async_start()
                await client.async_wait_connected(3)
                with pytest.raises(ht.RokiMqttError, match="read-only"):
                    await client.async_publish(mqtt.topic_for(HT_ID), b"invalid")
                reading = await ht._query(client)
                assert reading["heater_state"] == "heating"
                assert reading["heater_recirculation"] == "scheduled"
                assert reading["flow_raw"] == 12
                monkeypatch.setattr(ht, "TIMEOUT", 0.15)
                assert await ht._query(client) is None
                assert client.on_message is None
            finally:
                await client.async_stop()
            await asyncio.wait_for(closed.wait(), 3)
        with pytest.raises(ht.RokiMqttError, match="disconnected"):
            await client.request_status()

    asyncio.run(run())
    assert subscriptions == [mqtt_string(mqtt.topic_for(app)) + b"\x00"]
    expected = mqtt_string(mqtt.topic_for(HT_ID)) + app.encode("ascii") + bytes([190, 0])
    assert writes == [(0x30, expected)] * 2


def test_ht_mqtt_disconnect_and_retained(monkeypatch):
    class Client:
        app_guid_is_local = False

        async def async_get_app_guid(self):
            return _RecordingMqtt.app_guid

    class Broker(mqtt.RokiMqttClient):
        async def async_start(self):
            self._connected.set()
            self._reader = asyncio.StreamReader()
            for flag in (0x31, 0x32, 0x38):
                self._reader.feed_data(bytes([flag, len(HT_FRAME)]) + HT_FRAME)
                assert await self._read_packet() == (0, b"")

        async def async_publish(self, topic, payload):
            self.on_message(mqtt.topic_for(self.app_guid), HT_FRAME)
            self.disconnected.set()

    async def run():
        queue = asyncio.Queue()
        task = asyncio.create_task(ht.observe(Client(), HT_ID, queue.put_nowait))
        try:
            assert (await asyncio.wait_for(queue.get(), 2))["heater_online"]
            assert await asyncio.wait_for(queue.get(), 2) == {"heater_read": "mqtt_disconnected"}
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

    monkeypatch.setattr(ht.HeaterMqttClient, "async_start", Broker.async_start)
    monkeypatch.setattr(ht.HeaterMqttClient, "async_publish", Broker.async_publish)
    asyncio.run(run())


class _HeaterClient(_PollClient):
    def __init__(self, row, result):
        super().__init__()
        self.rows = [row]
        self.result = result

    async def async_get_devices(self):
        if isinstance(self.rows, Exception):
            raise self.rows
        return self.rows

    async def async_get_properties(self, guid):
        self.polls.append(guid)
        if guid == REST_GUID:
            return {"level": 2}
        if isinstance(self.result, Exception):
            raise self.result
        return self.result


def _heater_refresh(instance):
    instance._heater_due = 0
    instance.data = asyncio.run(instance._async_update_data())
    return instance.data["heater"]


@pytest.mark.parametrize("source", [0, 1, None])
def test_ht520_fallback_is_read_only_even_in_mixed_accounts(source):
    heater = dict(HEATER, deviceSource=source, dc="RYYJ")
    instance = _poll_coordinator([heater, REST_DEVICE, MQTT_DEVICE], {MQTT_GUID: {"level": 1}})
    instance.client = _HeaterClient(heater, api.RokiApiError("sensitive", rc=1007))
    assert _heater_refresh(instance) == {"heater_online": True, "heater_read": "rc_1007"}
    assert instance.online_state("heater") is True
    assert instance.data[REST_GUID] == {"level": 2}
    assert instance.mqtt_device_ids == [MQTT_GUID]
    assert instance._index().rest_ids == {REST_GUID}
    assert instance.client.polls == [REST_GUID, "heater"]
    asyncio.run(instance._async_update_data())
    assert instance.client.polls.count("heater") == 1
    instance._handle_sse_event({"deviceId": "heater", "data": {"level": 9}})
    assert "level" not in instance.data["heater"]
    instance._mqtt = _RecordingMqtt()
    with pytest.raises(api.RokiApiError, match="read-only"):
        asyncio.run(instance.async_set_power("heater", True))
    with pytest.raises(api.RokiApiError, match="read-only"):
        asyncio.run(instance.async_set_timing("heater", 10, level=1))
    with pytest.raises(api.RokiApiError, match="read-only"):
        instance.learn_start("heater")
    assert not instance._mqtt.published
    asyncio.run(instance._async_mqtt_poll(instance._mqtt))
    assert len(instance._mqtt.published) == 1  # The hood only.


def test_ht520_unknown_offline_removed_and_recovered():
    instance = _poll_coordinator([HEATER], {})
    client = instance.client = _HeaterClient(
        dict(HEATER, isConnected="?", inletWaterTemp=15), api.RokiApiError("private", status=502)
    )
    assert _heater_refresh(instance) == {
        "heater_online": None, "heater_read": "http_502", "inlet_water_temperature": 15
    }
    assert instance.online_state("heater") is None
    client.rows = [dict(HEATER, isConnected="0")]
    assert _heater_refresh(instance) == {"heater_online": False, "heater_read": "offline"}
    assert instance.online_state("heater") is False
    client.rows = []
    assert _heater_refresh(instance) == {"heater_read": "not_listed"}
    assert client.polls == ["heater"]
    client.rows = [HEATER]
    client.result = {"outletWaterTemp": "38.5", "setWaterTemp": 40, "isHeating": "false",
                     "inletWaterTemp": 65535, "token": "sensitive", "level": 3}
    assert _heater_refresh(instance) == {
        "heater_online": True, "heater_read": "ok", "outlet_water_temperature": 38.5,
        "target_water_temperature": 40, "water_heating": False,
    }
    client.result = {"outletWaterTemp": "NaN", "isHeating": 2, "temp": 99}
    assert _heater_refresh(instance) == {"heater_online": True, "heater_read": "unmapped"}
    client.result = {}
    assert _heater_refresh(instance) == {"heater_online": True, "heater_read": "empty"}
    client.rows = api.RokiApiError("sensitive", status=503)
    assert _heater_refresh(instance) == {"heater_read": "list_http_503"}
    assert instance.online_state("heater") is None


@pytest.mark.parametrize("stage", ["rows", "result"])
def test_ht520_does_not_hide_auth_failure(stage):
    instance = _poll_coordinator([HEATER], {})
    instance.client = _HeaterClient(HEATER, {})
    setattr(instance.client, stage, api.RokiAuthError("expired"))
    with pytest.raises(coordinator_module.ConfigEntryAuthFailed):
        _heater_refresh(instance)


def test_a_pushed_hood_is_not_polled_over_rest():
    # The REST endpoint only answers with the cloud's cache for MQTT hoods;
    # asking on every interval overwrote each fresh frame with a stale one.
    instance = _poll_coordinator(
        [MQTT_DEVICE, REST_DEVICE],
        {
            MQTT_GUID: {"workStatus": 1, "level": 2},
            REST_GUID: {"power": 1},
        },
    )
    asyncio.run(instance._async_update_data())
    assert MQTT_GUID not in instance.client.polls
    assert REST_GUID in instance.client.polls


def test_a_hood_that_never_reported_is_polled_once_to_seed_it():
    # Before the first frame lands the entities would read "unavailable"; one
    # poll gives them something to show -- but an empty answer must not blank
    # the device either.
    instance = _poll_coordinator([MQTT_DEVICE], {})
    data = asyncio.run(instance._async_update_data())
    assert instance.client.polls == [MQTT_GUID]
    assert MQTT_GUID not in data


def test_turning_push_off_falls_back_to_polling_every_device():
    instance = _poll_coordinator(
        [MQTT_DEVICE, REST_DEVICE],
        {MQTT_GUID: {"workStatus": 1}, REST_DEVICE["guid"]: {"power": 1}},
        enable_sse=False,
    )
    asyncio.run(instance._async_update_data())
    assert set(instance.client.polls) == {MQTT_GUID, REST_GUID}


def test_one_failed_poll_keeps_that_devices_previous_frame():
    other = {
        "guid": "R9700abcdef09999",
        "name": "烤箱9700",
        "dt": "R9700",
        "deviceSource": 1,
    }
    instance = _poll_coordinator(
        [REST_DEVICE, other],
        {REST_GUID: {"power": 1}, other["guid"]: {"power": 0}},
    )

    async def boom(guid: str) -> dict[str, Any]:
        if guid == other["guid"]:
            raise coordinator_module.RokiApiError("cloud down")
        return {"power": 1}

    instance.client.async_get_properties = boom
    data = asyncio.run(instance._async_update_data())
    assert data[other["guid"]] == {"power": 0}
    assert data[REST_GUID] == {"power": 1}


def test_the_sse_flag_is_not_waiting_for_the_first_event():
    instance = _make_coordinator([REST_DEVICE])
    instance._sse_connected = False
    instance._on_sse_open()
    assert instance._sse_connected is True


def test_a_slow_cloud_does_not_stack_online_refreshes():
    instance = _make_coordinator([REST_DEVICE])
    instance._online_task = None
    instance._schedule_online_refresh()
    instance._schedule_online_refresh()
    assert instance.hass.foreground == 1


# -- batched property polling -------------------------------------------


OTHER_REST = {
    "guid": "R9700abcdef09999",
    "name": "烤箱9700",
    "dt": "R9700",
    "deviceSource": 1,
}


class _BatchClient(_PollClient):
    """A poll client that also answers the batch form."""

    supports_batch = True

    def __init__(self, properties=None, batch=None, error=None):
        super().__init__(properties)
        self.batch = batch or {}
        self.error = error
        self.batch_calls: list[list[str]] = []

    async def async_get_properties_many(self, guids):
        self.batch_calls.append(list(guids))
        if self.error is not None:
            raise self.error
        return {
            guid: dict(value) for guid, value in self.batch.items() if guid in guids
        }


class _ExpiredClient(_BatchClient):
    """Every request, batched or not, reports an expired session."""

    def __init__(self) -> None:
        super().__init__(error=coordinator_module.RokiAuthError("HTTP 401"))

    async def async_get_properties(self, guid):
        self.polls.append(guid)
        raise coordinator_module.RokiAuthError("HTTP 401")


def _batch_coordinator(batch=None, error=None, data=None):
    devices = [REST_DEVICE, OTHER_REST]
    instance = _make_coordinator(devices)
    instance.client = _BatchClient(data or {}, batch=batch, error=error)
    instance.data = dict(data or {})
    return instance


def test_two_devices_are_asked_for_in_one_request():
    instance = _batch_coordinator(
        batch={REST_GUID: {"power": 1}, OTHER_REST["guid"]: {"power": 0}}
    )
    data = asyncio.run(instance._async_update_data())

    assert instance.client.batch_calls == [[REST_GUID, OTHER_REST["guid"]]]
    assert instance.client.polls == []  # no per-device request was needed
    assert data[REST_GUID] == {"power": 1}
    assert data[OTHER_REST["guid"]] == {"power": 0}


def test_a_partial_batch_only_re_asks_the_devices_it_missed():
    instance = _batch_coordinator(
        batch={REST_GUID: {"power": 1}},
        data={REST_GUID: {"power": 1}, OTHER_REST["guid"]: {"power": 0}},
    )
    data = asyncio.run(instance._async_update_data())

    assert instance.client.polls == [OTHER_REST["guid"]]
    assert data[REST_GUID] == {"power": 1}
    assert data[OTHER_REST["guid"]] == {"power": 0}
    assert instance._batch_unsupported is False


def test_a_cloud_that_ignores_the_list_falls_back_and_stays_fallen_back():
    # The endpoint answers for the first device only when the backend does not
    # understand a list; that must be detected once, not every interval.
    instance = _batch_coordinator(
        batch={},
        data={REST_GUID: {"power": 1}, OTHER_REST["guid"]: {"power": 0}},
    )
    data = asyncio.run(instance._async_update_data())

    assert instance._batch_unsupported is True
    assert set(instance.client.polls) == {REST_GUID, OTHER_REST["guid"]}
    assert data[REST_GUID] == {"power": 1}

    instance.client.polls.clear()
    asyncio.run(instance._async_update_data())
    assert len(instance.client.batch_calls) == 1  # not asked again
    assert set(instance.client.polls) == {REST_GUID, OTHER_REST["guid"]}


def test_a_rejected_batch_is_not_an_outage():
    instance = _batch_coordinator(
        error=coordinator_module.RokiApiError("bad request"),
        data={REST_GUID: {"power": 1}, OTHER_REST["guid"]: {"power": 0}},
    )
    data = asyncio.run(instance._async_update_data())

    assert instance._batch_unsupported is True
    assert data[REST_GUID] == {"power": 1}
    assert data[OTHER_REST["guid"]] == {"power": 0}


def test_a_batch_refused_for_auth_falls_back_instead_of_asking_for_a_reauth():
    # A 401/403 on the batched endpoint describes that request, not the account:
    # a gateway rejecting the list form looks exactly like it.  The per-device
    # calls are what decides whether the session expired -- raising
    # ConfigEntryAuthFailed from the batch started a reauth flow that could
    # never succeed and repeated on every reload.
    instance = _batch_coordinator(
        error=coordinator_module.RokiAuthError("HTTP 403: denied"),
        data={REST_GUID: {"power": 1}, OTHER_REST["guid"]: {"power": 0}},
    )
    data = asyncio.run(instance._async_update_data())

    assert instance._batch_unsupported is True
    assert set(instance.client.polls) == {REST_GUID, OTHER_REST["guid"]}
    assert data[REST_GUID] == {"power": 1}
    assert data[OTHER_REST["guid"]] == {"power": 0}


def test_an_expired_session_still_reaches_the_reauth_flow():
    # The fallback must not swallow a genuinely expired token: when the
    # per-device calls fail the same way, the auth failure is still raised.
    instance = _batch_coordinator(
        data={REST_GUID: {"power": 1}, OTHER_REST["guid"]: {"power": 1}},
    )
    instance.client = _ExpiredClient()

    with pytest.raises(coordinator_module.ConfigEntryAuthFailed):
        asyncio.run(instance._async_update_data())

    assert len(instance.client.batch_calls) == 1
    assert set(instance.client.polls) == {REST_GUID, OTHER_REST["guid"]}


def test_one_device_is_never_batched():
    instance = _batch_coordinator(batch={REST_GUID: {"power": 1}})
    instance.devices = [REST_DEVICE]
    asyncio.run(instance._async_update_data())

    assert instance.client.batch_calls == []
    assert instance.client.polls == [REST_GUID]


# -- idle back-off ------------------------------------------------------

IDLE_STATE = {"workStatus": 0, "fanLevel": 0, "remainingTime": 0}
ACTIVE_STATE = {"workStatus": 2, "fanLevel": 2, "remainingTime": 0}


def _idle_coordinator(state=None, *, scan_interval=30, sse=True):
    """A REST-only coordinator whose cloud answers ``state`` every poll."""
    payload = dict(state or IDLE_STATE)
    instance = _batch_coordinator(
        batch={REST_GUID: payload, OTHER_REST["guid"]: dict(payload)},
    )
    instance.update_interval = datetime.timedelta(seconds=scan_interval)
    instance._sse_connected = sse
    return instance


def test_a_quiet_fleet_is_polled_less_often():
    # Two consecutive idle polls are what authorise the stretch; the first one
    # only records a strike, so a hood that flickers cannot make it oscillate.
    instance = _idle_coordinator()
    asyncio.run(instance._async_update_data())
    assert instance.update_interval == datetime.timedelta(seconds=30)

    asyncio.run(instance._async_update_data())
    assert instance.update_interval == datetime.timedelta(
        seconds=30 * const.IDLE_POLL_STRETCH_SSE
    )


def test_without_sse_the_stretch_is_shorter():
    # With pushes delivering changes the poll is a safety net; without them it
    # is the only source, so it may only be stretched half as far.
    instance = _idle_coordinator(sse=False)
    asyncio.run(instance._async_update_data())
    asyncio.run(instance._async_update_data())
    assert instance.update_interval == datetime.timedelta(
        seconds=30 * const.IDLE_POLL_STRETCH_PLAIN
    )


def test_a_running_hood_keeps_the_normal_interval():
    instance = _idle_coordinator(ACTIVE_STATE)
    for _ in range(4):
        asyncio.run(instance._async_update_data())
    assert instance.update_interval == datetime.timedelta(seconds=30)


def test_an_armed_countdown_keeps_the_normal_interval():
    # While a countdown is being watched the poll is what confirms the shut-off
    # actually happened, so it must not slow down.
    instance = _idle_coordinator()
    instance._countdowns[REST_GUID] = object()
    for _ in range(4):
        asyncio.run(instance._async_update_data())
    assert instance.update_interval == datetime.timedelta(seconds=30)


def test_the_fleet_coming_back_resumes_the_normal_interval():
    instance = _idle_coordinator()
    asyncio.run(instance._async_update_data())
    asyncio.run(instance._async_update_data())
    assert instance.update_interval > datetime.timedelta(seconds=30)

    instance.client.batch = {
        REST_GUID: dict(ACTIVE_STATE),
        OTHER_REST["guid"]: dict(ACTIVE_STATE),
    }
    asyncio.run(instance._async_update_data())
    assert instance.update_interval == datetime.timedelta(seconds=30)


def test_the_stretch_has_a_ceiling():
    # A user who already runs a slow interval must not end up slower than the
    # documented ceiling just because the fleet is idle.
    instance = _idle_coordinator(scan_interval=200)
    asyncio.run(instance._async_update_data())
    asyncio.run(instance._async_update_data())
    assert instance.update_interval == datetime.timedelta(
        seconds=const.IDLE_POLL_MAX_SECONDS
    )


# -- device index -------------------------------------------------------


def test_the_index_answers_every_lookup_without_walking_the_devices():
    instance = _make_coordinator([MQTT_DEVICE, REST_DEVICE])
    assert instance.device_ids == [MQTT_GUID, REST_GUID]
    assert instance.mqtt_device_ids == [MQTT_GUID]
    assert instance.is_rest_device(REST_GUID) is True
    assert instance.is_rest_device(MQTT_GUID) is False
    assert instance.is_rest_device("R0000unknown00000") is False
    assert instance.device_info_for(REST_GUID) is REST_DEVICE
    # An unknown guid still has to show up as itself, never as a real device.
    assert instance.device_info_for("R0000unknown00000") == {
        "guid": "R0000unknown00000",
        "name": "R0000unknown00000",
    }


def test_the_index_is_built_once_per_device_list():
    instance = _make_coordinator([MQTT_DEVICE, REST_DEVICE])
    index = instance._index()
    # Reading through the public API must not build a second index.
    assert instance.device_ids == [MQTT_GUID, REST_GUID]
    assert instance.mqtt_device_ids == [MQTT_GUID]
    assert instance.is_rest_device(REST_GUID) is True
    assert instance.device_info_for(MQTT_GUID) is MQTT_DEVICE
    assert instance._index() is index


def test_replacing_the_device_list_rebuilds_the_index():
    # A rescan swaps the list in; the cached index must not outlive it.
    instance = _make_coordinator([MQTT_DEVICE])
    first = instance._index()
    assert instance.mqtt_device_ids == [MQTT_GUID]
    instance.devices = [REST_DEVICE]
    assert instance._index() is not first
    assert instance.mqtt_device_ids == []
    assert instance.is_rest_device(REST_GUID) is True
    assert instance.device_info_for(MQTT_GUID)["name"] == MQTT_GUID


# -- publishing only real changes --------------------------------------


def test_a_healthy_snapshot_is_passed_through_without_a_copy():
    instance = _make_coordinator([REST_DEVICE])
    instance.data = {REST_GUID: {"level": 2}}
    snapshot = {REST_GUID: {"level": 2}}
    assert instance._debounce_empty_snapshots(snapshot) is snapshot


def test_an_empty_snapshot_is_still_held_during_the_grace_window():
    instance = _make_coordinator([REST_DEVICE])
    instance.data = {REST_GUID: {"level": 2}}
    held = instance._debounce_empty_snapshots({REST_GUID: {}})
    assert held == {REST_GUID: {"level": 2}}


def test_an_empty_snapshot_that_persists_is_accepted():
    instance = _make_coordinator([REST_DEVICE])
    instance.data = {REST_GUID: {"level": 2}}
    instance._empty_since = {
        REST_GUID: time.monotonic() - (const.COUNTDOWN_EMPTY_GRACE_SECONDS + 1)
    }
    assert instance._debounce_empty_snapshots({REST_GUID: {}}) == {REST_GUID: {}}
    assert REST_GUID not in instance._empty_since


def test_a_frame_that_repeats_the_state_is_not_published_again():
    instance = _make_coordinator([REST_DEVICE])
    data = {REST_GUID: {"level": 2, "working_status": 1}}
    instance.data = data
    instance._last_publish[REST_GUID] = time.monotonic()
    # The SSE stream and the 10 s MQTT poll both repeat the current snapshot;
    # normalisation makes "2" and 2 the same value.
    instance.async_apply(REST_GUID, {"level": "2", "working_status": "1"})
    assert instance.data is data


def test_a_repeated_frame_is_still_published_once_the_window_passes():
    # Dropping identical frames must not freeze the connectivity sensor's
    # "last report" attribute: once the silence window has passed, the repeated
    # frame is published and the attribute moves again.
    instance = _make_coordinator([REST_DEVICE])
    instance.data = {REST_GUID: {"level": 2}}
    window = instance._mqtt_poll_interval * const.OFFLINE_AFTER_POLLS
    instance._last_publish[REST_GUID] = time.monotonic() - (window + 1)

    instance.async_apply(REST_GUID, {"level": 2})
    assert instance.data[REST_GUID] == {"level": 2}
    assert instance._last_publish[REST_GUID] > time.monotonic() - 1


def test_a_frame_with_a_new_key_is_published_even_when_it_is_none():
    instance = _make_coordinator([REST_DEVICE])
    data = {REST_GUID: {"level": 2}}
    instance.data = data
    # A property that appears with a null value is news: prop() decides by
    # membership, not by truthiness.
    instance.async_apply(REST_GUID, {"timing": None})
    assert instance.data is not data
    assert "timing" in instance.data[REST_GUID]


def test_a_frame_with_a_changed_value_is_published():
    instance = _make_coordinator([REST_DEVICE])
    data = {REST_GUID: {"level": 2}}
    instance.data = data
    instance.async_apply(REST_GUID, {"level": 3})
    assert instance.data is not data
    assert instance.data[REST_GUID] == {"level": 3}


def test_a_first_frame_for_an_unknown_device_is_published():
    instance = _make_coordinator([REST_DEVICE])
    instance.data = {}
    instance.async_apply(REST_GUID, {"level": 2})
    assert instance.data == {REST_GUID: {"level": 2}}
