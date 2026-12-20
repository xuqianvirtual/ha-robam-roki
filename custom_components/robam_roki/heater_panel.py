"""Shared entity checks for the HT520 device page."""

from __future__ import annotations

from typing import Any

from homeassistant.exceptions import HomeAssistantError

from .entity import RokiEntity
from .heater_control import ControlError, Request, direct_admin


def panel_device(coordinator: Any, device: dict[str, Any]) -> bool:
    """Only show the panel for the single, supported appliance binding."""
    return (
        len(coordinator.devices) == 1
        and device.get("dt") == "HT520" and device.get("dc") == "RRSQ"
        and str(device.get("deviceSource")) == "0"
    )


class HeaterPanelEntity(RokiEntity):
    """Each control requires its own fresh on-site confirmation."""

    _attr_has_entity_name = True

    def __init__(self, coordinator: Any, device: dict[str, Any]) -> None:
        super().__init__(coordinator, device)
        self._attr_unique_id = f"{self._device_id}_{self._attr_translation_key}"

    @property
    def available(self) -> bool:
        return (
            super().available and self.coordinator.heater_panel_ready(self._device_id)
            and self.prop("heater_read") == "mqtt_ok"
        )

    def allows(self, request: Request) -> bool:
        if not self.coordinator.heater_panel_armed(self._device_id):
            return False
        try:
            request.check(self.properties)
        except ControlError:
            return False
        return True

    async def _submit(self, request: Request | None = None) -> None:
        try:
            user_id = await direct_admin(self.hass, getattr(self, "_context", None))
            if request is None:
                self.coordinator.confirm_heater_panel(self._device_id, user_id)
            else:
                await self.coordinator.async_panel_action(self._device_id, user_id, request)
        except ControlError as error:
            raise HomeAssistantError(str(error)) from None
