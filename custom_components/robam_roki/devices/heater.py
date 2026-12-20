"""HT520(A) supports observation only, even with custom control profiles."""

from typing import Any

from homeassistant.components.sensor import SensorDeviceClass, SensorStateClass
from homeassistant.const import EntityCategory, UnitOfTemperature

from ..heater import fault_history
from .base import BinarySensorSpec, RokiDeviceDriver, SensorSpec

_MODES = {0: "smart", 1: "kitchen", 2: "infant", 3: "senior", 4: "bathtub"}
_FAULTS = {0: "zero", 7: "return_water"}


def _label(mapping: dict[int, str], code: Any) -> str | None:
    if type(code) is not int or not 0 <= code < 255:
        return None
    return mapping.get(code, "unmapped")


class HeaterDriver(RokiDeviceDriver):
    category_name = "Water heater"

    def _faults(self) -> list[dict[str, Any]]:
        return fault_history(self.coordinator.entry.data, self.device_id)

    def _last_fault(self, _: dict[str, Any]) -> str | None:
        events = self._faults()
        return _label(_FAULTS, events[0]["code"]) if events else "no_history"

    def _fault_attrs(self, _: dict[str, Any]) -> dict[str, Any]:
        events = self._faults()
        return {**events[0], "history": events} if events else {}

    def _build_sensors(self) -> list[SensorSpec]:
        return [
            SensorSpec(
                key="heater_read",
                translation_key="heater_read",
                attrs_fn=lambda data: {
                    k: data[k]
                    for k in ("samples", "last_reply", "tls_version", "mqtt_port", "app_permission_hint")
                    if k in data
                },
                entity_category=EntityCategory.DIAGNOSTIC,
            ),
            SensorSpec(
                key="heater_state",
                translation_key="heater_state",
                device_class=SensorDeviceClass.ENUM,
                options=("off", "standby", "heating"),
            ),
            SensorSpec(
                key="heater_work_mode",
                translation_key="heater_work_mode",
                device_class=SensorDeviceClass.ENUM,
                options=(*_MODES.values(), "unmapped"),
                value_fn=lambda data: _label(_MODES, data.get("heater_work_mode_code")),
            ),
            SensorSpec(
                key="heater_work_mode_code",
                translation_key="heater_work_mode_code",
                entity_category=EntityCategory.DIAGNOSTIC,
            ),
            SensorSpec(
                key="heater_recirculation",
                translation_key="heater_recirculation",
                device_class=SensorDeviceClass.ENUM,
                options=("off", "immediate", "scheduled"),
            ),
            SensorSpec(
                key="heater_flow_signal",
                translation_key="heater_flow_signal",
                device_class=SensorDeviceClass.ENUM,
                options=("zero", "nonzero"),
                attrs_fn=lambda data: {
                    k: data[k]
                    for k in ("flow_raw", "amount_raw", "duration_raw")
                    if k in data
                },
                entity_category=EntityCategory.DIAGNOSTIC,
            ),
            SensorSpec(
                key="heater_fault",
                translation_key="heater_fault",
                device_class=SensorDeviceClass.ENUM,
                options=(*_FAULTS.values(), "unmapped"),
                value_fn=lambda data: _label(_FAULTS, data.get("fault_code")),
            ),
            SensorSpec(
                key="heater_last_fault",
                translation_key="heater_last_fault",
                device_class=SensorDeviceClass.ENUM,
                options=("no_history", "return_water", "unmapped"),
                value_fn=self._last_fault,
                attrs_fn=self._fault_attrs,
                entity_category=EntityCategory.DIAGNOSTIC,
            ),
            SensorSpec(
                key="fault_code",
                translation_key="fault_code",
                entity_category=EntityCategory.DIAGNOSTIC,
            ),
            *(
                SensorSpec(
                    key=key,
                    translation_key=key,
                    device_class=SensorDeviceClass.TEMPERATURE,
                    state_class=SensorStateClass.MEASUREMENT,
                    unit_of_measurement=UnitOfTemperature.CELSIUS,
                )
                for key in (
                    "outlet_water_temperature",
                    "inlet_water_temperature",
                    "target_water_temperature",
                )
            ),
        ]

    def _build_binary_sensors(self) -> list[BinarySensorSpec]:
        return [
            BinarySensorSpec(
                key="water_heating",
                translation_key="water_heating",
            ),
            BinarySensorSpec(
                key="heater_boost_enabled",
                translation_key="heater_boost_enabled",
            ),
        ]
