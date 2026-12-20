"""Dedicated, non-optimistic HT520 power switch."""

from __future__ import annotations

from typing import Any

from homeassistant.components.switch import SwitchEntity
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .heater_control import Request
from .heater_panel import HeaterPanelEntity, panel_device


async def async_setup_entry(
    hass: HomeAssistant, entry: ConfigEntry, async_add_entities: AddEntitiesCallback,
) -> None:
    coordinator = entry.runtime_data.coordinator
    async_add_entities(
        HeaterPower(coordinator, device)
        for device in coordinator.devices if panel_device(coordinator, device)
    )


class HeaterPower(HeaterPanelEntity, SwitchEntity):
    _attr_translation_key = "heater_power"
    _attr_icon = "mdi:power"

    @property
    def is_on(self) -> bool | None:
        return {"off": False, "standby": True, "heating": True}.get(self.prop("heater_state"))

    @property
    def available(self) -> bool:
        return super().available and self.allows(Request("turn_off" if self.is_on else "turn_on"))

    async def async_turn_on(self, **kwargs: Any) -> None:
        await self._submit(Request("turn_on"))

    async def async_turn_off(self, **kwargs: Any) -> None:
        await self._submit(Request("turn_off"))
