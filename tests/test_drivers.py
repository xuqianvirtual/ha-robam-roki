"""Test the Python device drivers, factories and telemetry parsing.

The categories served by a built-in YAML profile (stove, dishwasher, water
purifier, and the thermal family through its model overrides) are covered by
tests/test_behavior_golden.py instead.
"""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock

from homeassistant.components.sensor import SensorDeviceClass

from custom_components.robam_roki.devices import (
    GenericDriver,
    HoodDriver,
    MicrowaveDriver,
    OvenDriver,
    SteamOvenDriver,
    SterilizerDriver,
    ThermalCookerDriver,
    get_driver_for_device,
)
from custom_components.robam_roki.devices.thermal import (
    COOLDOWN_FAN_W,
    HOLD_POWER_W,
    PREHEAT_POWER_W,
)


def test_ht520_takes_priority_over_hood_controls_and_profiles():
    coordinator = MagicMock()
    driver = get_driver_for_device(
        coordinator, {"dc": "RYYJ", "dt": "RHT520A", "guid": "heater"}
    )
    assert not driver.commands()
    assert not driver.available_capabilities(allow_unverified=True)
    assert {spec.key for spec in driver.sensors()} == {
        "heater_read", "inlet_water_temperature", "outlet_water_temperature",
        "target_water_temperature", "fault_code",
        "heater_state", "heater_work_mode_code", "heater_recirculation",
        "heater_flow_signal", "heater_work_mode", "heater_fault", "heater_last_fault",
    }
    assert {spec.key for spec in driver.binary_sensors()} == {
        "water_heating", "heater_boost_enabled",
    }
    sensors = {spec.key: spec for spec in driver.sensors()}
    assert sensors["heater_flow_signal"].attrs_fn({"flow_raw": 0, "other": 2}) == {"flow_raw": 0}
    assert sensors["heater_read"].attrs_fn({"app_permission_hint": "restricted", "other": 1}) == {
        "app_permission_hint": "restricted",
    }


def test_ht520_display_and_history_are_distinct_from_live_codes():
    coordinator = MagicMock()
    coordinator.entry.data = {}
    driver = get_driver_for_device(coordinator, {"dt": "HT520", "guid": "heater"})
    sensors = {s.key: s for s in driver.sensors()}
    heating = next(s for s in driver.binary_sensors() if s.key == "water_heating")
    assert heating.device_class is None
    mode = sensors["heater_work_mode"].value_fn
    for code, label in enumerate(("smart", "kitchen", "infant", "senior", "bathtub")):
        assert mode({"heater_work_mode_code": code}) == label
    assert mode({"heater_work_mode_code": 5}) == "unmapped"
    assert mode({}) is None
    current = sensors["heater_fault"].value_fn
    assert current({}) is None
    assert current({"fault_code": 255}) is None
    assert current({"fault_code": 7}) == "return_water"
    assert current({"fault_code": 9}) == "unmapped"
    last = sensors["heater_last_fault"]
    assert last.value_fn({}) == "no_history"
    assert not last.attrs_fn({})
    events = [{"code": 7, "reported_at": "t1", "changed_at": "t2", "next_code": 0}]
    coordinator.entry.data = {"ht520_fault_history": {"heater": events, "other": [{"code": 9}]}}
    for snapshot in ({"fault_code": 0}, {"heater_read": "mqtt_disconnected"}):
        assert last.value_fn(snapshot) == "return_water"
        assert last.attrs_fn(snapshot) == {**events[0], "history": events}
    assert current({"fault_code": 0}) == "zero"
    root = Path(__file__).resolve().parents[1] / "custom_components" / "robam_roki"
    for path in ("strings.json", "translations/en.json", "translations/zh-Hans.json"):
        entities = json.loads((root / path).read_text(encoding="utf-8"))["entity"]
        for key in ("heater_work_mode", "heater_fault", "heater_last_fault"):
            assert set(entities["sensor"][key]["state"]) == set(sensors[key].options)
        states = entities["binary_sensor"]["water_heating"]["state"]
        assert set(states) == {"on", "off"}
        if "zh-Hans" in path:
            assert states == {"on": "加热中", "off": "未加热"}


def test_driver_factory_resolution():
    coordinator = MagicMock()

    assert isinstance(get_driver_for_device(coordinator, {"dc": "RYYJ"}), HoodDriver)
    # The stove / dishwasher / water purifier left the registry in P3-F: their
    # entities come from a built-in YAML profile, so without any profile
    # loaded (this coordinator has no usable one) they fall back to the raw
    # telemetry driver.  tests/test_behavior_golden.py covers the profile path.
    assert isinstance(get_driver_for_device(coordinator, {"dc": "RRQZ"}), GenericDriver)
    assert isinstance(get_driver_for_device(coordinator, {"dc": "RXWJ"}), GenericDriver)
    assert isinstance(get_driver_for_device(coordinator, {"dc": "RJSQ"}), GenericDriver)
    assert isinstance(get_driver_for_device(coordinator, {"dc": "RZQL"}), SteamOvenDriver)
    assert isinstance(get_driver_for_device(coordinator, {"dc": "RZKY"}), SteamOvenDriver)
    assert isinstance(get_driver_for_device(coordinator, {"dc": "RDKX"}), OvenDriver)
    assert isinstance(get_driver_for_device(coordinator, {"dc": "RWBL"}), MicrowaveDriver)
    assert isinstance(get_driver_for_device(coordinator, {"dc": "RXDG"}), SterilizerDriver)
    assert isinstance(get_driver_for_device(coordinator, {"dc": "UNKNOWN"}), GenericDriver)
    assert isinstance(get_driver_for_device(coordinator, {}), HoodDriver)


def test_hood_driver_work_status():
    # The ROKI protocol only reports workStatus 0/1; 延时关机 is derived from
    # the countdown in the same 131 frame, matching the Huawei A3C5 status
    # enum (100=关机, 101=开机, 102=延时关机) without inventing a third code.
    # The value is a machine key: the label lives in the translations, so
    # rewording it cannot rewrite the recorder or a user's automation.
    coordinator = MagicMock()
    guid = "RYYJ000000000001"
    driver = HoodDriver(coordinator, {"guid": guid, "dc": "RYYJ", "dt": "82-i1"})

    sensor_map = {s.key: s for s in driver.sensors()}
    spec = sensor_map["work_status"]
    value_fn = spec.value_fn
    assert value_fn({"workStatus": 0, "level": 0}) == "off"
    assert value_fn({"workStatus": 1, "level": 3, "timing": 0}) == "on"
    assert value_fn({"workStatus": 1, "level": 3, "timing": 15}) == "delayed_off"
    # The write API's optimistic state spells it working_status.
    assert value_fn({"working_status": 1, "timing": 5}) == "delayed_off"
    # ENUM sensors must declare the values they can report.
    assert spec.device_class == SensorDeviceClass.ENUM
    assert spec.options == ("off", "on", "delayed_off")

    attrs_fn = sensor_map["work_status"].attrs_fn
    assert attrs_fn({"workStatus": 1, "timing": 15}) == {
        "raw_status": 1,
        "countdown": 15,
    }


# The stove / dishwasher / water purifier telemetry tests moved to
# tests/test_behavior_golden.py, which compares the *rendered* entities of those
# (now YAML-driven) categories against tests/fixtures/behavior/<dc>.json -- the
# golden baseline captured from the Python drivers this file used to test.


def test_thermal_cooker_telemetry():
    coordinator = MagicMock()
    guid = "RZQL000000000001"
    driver = SteamOvenDriver(coordinator, {"guid": guid, "dc": "RZQL"})

    coordinator.data = {
        guid: {
            "workStatus": 3,
            "temp": 100,
            "setTemp": 100,
            "remainTime": 25,
            "doorOpen": 0,
            "alarm": 0,
        }
    }

    sensor_map = {s.key: s for s in driver.sensors()}
    assert sensor_map["work_status"].value_fn(coordinator.data[guid]) == "cooking"
    assert sensor_map["current_temperature"].value_fn(coordinator.data[guid]) == 100
    assert sensor_map["target_temperature"].value_fn(coordinator.data[guid]) == 100
    assert sensor_map["remaining_time"].value_fn(coordinator.data[guid]) == 25

    bsensor_map = {b.key: b for b in driver.binary_sensors()}
    assert bsensor_map["door"].is_on_fn(coordinator.data[guid]) is False
    assert bsensor_map["alarm"].is_on_fn(coordinator.data[guid]) is False


def test_steam_oven_micro_wave_payload():
    """C98A-D3P (dc RZKY) reports workState / curTopTemp / totalRemainSeonds."""
    coordinator = MagicMock()
    guid = "RZKY000000000002"
    driver = SteamOvenDriver(coordinator, {"guid": guid, "dc": "RZKY", "dt": "98AD3"})

    properties = {
        "workState": 2,
        "powerState": 2,
        "curTopTemp": 140,
        "curButtomTemp": 96,
        "curStageNum": 1,
        "stageTotalNum": 0,
        "stageOneSetTopTemp": 160,
        "stageOneSetButtomTemp": 160,
        "totalRemainSeonds": 1800,
        "doorState": 0,
        "faultCode": 0,
        "lightSwitch": 1,
    }

    sensor_map = {s.key: s for s in driver.sensors()}
    assert sensor_map["work_status"].value_fn(properties) == "preheating"
    assert sensor_map["work_status"].attrs_fn(properties)["work_state"] == 2
    assert sensor_map["current_temperature"].value_fn(properties) == 140
    assert sensor_map["top_temperature"].value_fn(properties) == 140
    assert sensor_map["bottom_temperature"].value_fn(properties) == 96
    assert sensor_map["target_temperature"].value_fn(properties) == 160
    assert sensor_map["remaining_time"].value_fn(properties) == 30
    assert sensor_map["stage"].value_fn(properties) == "单段"
    assert sensor_map["estimated_power"].value_fn(properties) == PREHEAT_POWER_W

    bsensor_map = {b.key: b for b in driver.binary_sensors()}
    assert bsensor_map["door"].is_on_fn(properties) is False
    assert bsensor_map["alarm"].is_on_fn(properties) is False
    assert bsensor_map["light"].is_on_fn(properties) is True

    properties.update({"workState": 3})
    assert sensor_map["work_status"].value_fn(properties) == "cooking"
    assert sensor_map["estimated_power"].value_fn(properties) == HOLD_POWER_W


def test_thermal_idle_is_not_always_off():
    """workState 0 is 关机 / 散热中 / 待机 depending on power and cavity heat."""
    coordinator = MagicMock()
    driver = SteamOvenDriver(coordinator, {"guid": "RZKY000000000003", "dc": "RZKY"})
    sensor_map = {s.key: s for s in driver.sensors()}

    unplugged = {"workState": 0, "powerState": 0, "curTopTemp": 30}
    assert sensor_map["work_status"].value_fn(unplugged) == "off"
    assert sensor_map["estimated_power"].value_fn(unplugged) == 0

    cooling = {"workState": 0, "powerState": 2, "curTopTemp": 130}
    assert sensor_map["work_status"].value_fn(cooling) == "cooling"
    assert sensor_map["estimated_power"].value_fn(cooling) == COOLDOWN_FAN_W

    idle = {"workState": 0, "powerState": 2, "curTopTemp": 35}
    assert sensor_map["work_status"].value_fn(idle) == "idle"
    assert sensor_map["estimated_power"].value_fn(idle) == 0


def test_thermal_status_is_an_enum_with_a_placeholder_for_unknown_codes():
    """Every value the hook can return must be one of the declared options.

    Home Assistant refuses to write a state for an ENUM sensor whose value is
    outside ``options``, so an unseen ``workState`` code has to land on a real
    option -- the raw number stays in the attributes.
    """
    coordinator = MagicMock()
    driver = SteamOvenDriver(coordinator, {"guid": "RZKY000000000004", "dc": "RZKY"})
    spec = {s.key: s for s in driver.sensors()}["work_status"]

    assert spec.device_class is SensorDeviceClass.ENUM
    assert spec.options is not None
    assert "unknown_state" in spec.options

    samples = [
        {"workState": code} for code in range(-1, 12)
    ] + [
        {"workState": 0, "powerState": 0},
        {"workState": 0, "powerState": 2, "curTopTemp": 200},
        {"workState": 0, "powerState": 2, "curTopTemp": 20},
        {},
    ]
    for sample in samples:
        value = spec.value_fn(sample)
        assert value is None or value in spec.options

    assert spec.value_fn({"workState": 9}) == "unknown_state"
    assert spec.attrs_fn({"workState": 9})["work_state"] == 9


def test_driver_factory_falls_back_to_properties():
    """An unknown dc still resolves a driver from the properties it reports."""
    coordinator = MagicMock()
    coordinator.data = {"X1": {"workState": 3, "curTopTemp": 120}}
    assert isinstance(
        get_driver_for_device(coordinator, {"guid": "X1", "dc": "RZKX"}),
        ThermalCookerDriver,
    )

    coordinator.data = {"X2": {"foo": "bar"}}
    assert isinstance(
        get_driver_for_device(coordinator, {"guid": "X2", "dc": "RZKX"}),
        GenericDriver,
    )

    coordinator.data = {"X3": {"level": 2}}
    assert isinstance(get_driver_for_device(coordinator, {"guid": "X3"}), HoodDriver)


def test_generic_driver_fallback():
    coordinator = MagicMock()
    guid = "MYSTERY000000001"
    driver = GenericDriver(coordinator, {"guid": guid, "dc": "SPECIAL_ROBOT"})

    coordinator.data = {guid: {"foo": "bar", "voltage": 220}}

    sensors = driver.sensors()
    assert len(sensors) == 1
    assert sensors[0].key == "raw_state"
    assert sensors[0].value_fn(coordinator.data[guid]) == "available"
    assert sensors[0].attrs_fn(coordinator.data[guid]) == {"foo": "bar", "voltage": 220}


class _FakeCoordinator:
    """A coordinator with just what the factory reads."""

    def __init__(self, profiles=None, data=None):
        self.profiles = profiles
        self.data = data or {}


def test_driver_factory_reuses_the_driver_for_one_device():
    """Every entity asks for its driver while being created; ask once."""
    coordinator = _FakeCoordinator()
    device = {"guid": "RYYJ000000000001", "dc": "RYYJ", "dt": "82-i1"}

    first = get_driver_for_device(coordinator, device)
    second = get_driver_for_device(coordinator, dict(device))

    assert isinstance(first, HoodDriver)
    assert second is first


def test_driver_cache_follows_a_profile_reload():
    """Reloading profiles replaces the list, which must invalidate the cache."""
    from custom_components.robam_roki.profiles import Profile

    device = {"guid": "RRQZ000000000001", "dc": "RRQZ", "dt": "T1"}
    stove = Profile(
        id="stove", source="builtin", path=None, dc="RRQZ", dt=["T1"]
    )
    coordinator = _FakeCoordinator(profiles=[stove])

    from custom_components.robam_roki.devices import ProfileDriver

    first = get_driver_for_device(coordinator, device)
    assert isinstance(first, ProfileDriver)
    assert get_driver_for_device(coordinator, device) is first

    # A reload hands the coordinator a new list object; the old entry is dead.
    coordinator.profiles = list(coordinator.profiles)
    again = get_driver_for_device(coordinator, device)
    assert isinstance(again, ProfileDriver)
    assert again is not first


def test_driver_fallback_from_properties_is_never_cached():
    """That answer can change the moment the appliance reports a temperature."""
    coordinator = _FakeCoordinator(data={"X1": {}})
    device = {"guid": "X1", "dc": "RZKX"}

    assert isinstance(get_driver_for_device(coordinator, device), GenericDriver)

    coordinator.data = {"X1": {"curTopTemp": 120}}
    assert isinstance(get_driver_for_device(coordinator, device), ThermalCookerDriver)


def test_driver_cache_is_per_coordinator():
    device = {"guid": "RYYJ000000000002", "dc": "RYYJ"}
    one, two = _FakeCoordinator(), _FakeCoordinator()

    assert get_driver_for_device(one, device) is not get_driver_for_device(two, device)
