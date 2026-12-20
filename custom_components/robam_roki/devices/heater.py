"""HT520(A) supports observation only, even with custom control profiles."""

from homeassistant.components.binary_sensor import BinarySensorDeviceClass
from homeassistant.components.sensor import SensorDeviceClass, SensorStateClass
from homeassistant.const import EntityCategory, UnitOfTemperature

from .base import BinarySensorSpec, RokiDeviceDriver, SensorSpec


class HeaterDriver(RokiDeviceDriver):
    category_name = "Water heater"

    def _build_sensors(self) -> list[SensorSpec]:
        return [
            SensorSpec(
                key="heater_read",
                translation_key="heater_read",
                attrs_fn=lambda data: {
                    k: data[k] for k in ("samples", "last_reply") if k in data
                },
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
                device_class=BinarySensorDeviceClass.HEAT,
            )
        ]
