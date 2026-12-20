"""Manual HT520 controls. No transport, arbitrary fields or automatic retries."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

MODES = {"smart": 0, "kitchen": 1}
OPERATIONS = ("turn_on", "turn_off", "set_temperature", "set_mode")


class ControlError(Exception):
    """Safe to show in the HA action dialog."""


def owner_id(rows: list[dict[str, Any]], guid: str, user: Any) -> int:
    """Require an unambiguous owner binding on the current cloud account."""
    matches = [row for row in rows if row.get("guid") == guid]
    uid = str(user)
    if (
        len(matches) != 1
        or matches[0].get("dt") != "HT520"
        or matches[0].get("dc") != "RRSQ"
        or str(matches[0].get("deviceSource")) != "0"
        or str(matches[0].get("ownerId")) != uid
        or not uid.isascii() or not uid.isdecimal() or not 10 <= len(uid) <= 19
        or not 0 < int(uid) < 2**63
    ):
        raise ControlError("无法确认 HT520 原始绑定账号或设备类型")
    return int(uid)


@dataclass(frozen=True, slots=True)
class Request:
    operation: str
    temperature: int | None = None
    mode: str | None = None

    def __post_init__(self) -> None:
        if self.operation not in OPERATIONS:
            raise ControlError("不支持此操作")
        if self.operation == "set_temperature":
            if type(self.temperature) is not int or not 40 <= self.temperature <= 42:
                raise ControlError("本版仅支持 40 至 42 °C 的整数设定值")
        elif self.temperature is not None:
            raise ControlError("该操作不能携带温度")
        if self.operation == "set_mode":
            if type(self.mode) is not str or self.mode not in MODES:
                raise ControlError("本版仅支持厨房和智感温")
        elif self.mode is not None:
            raise ControlError("该操作不能携带模式")

    def check(self, snapshot: dict[str, Any]) -> None:
        if snapshot.get("heater_read") != "mqtt_ok" or snapshot.get("heater_online") is not True:
            raise ControlError("没有实时回复")
        if snapshot.get("fault_code") != 0:
            raise ControlError("故障码非零或未知，请按原厂提示处理")
        if snapshot.get("app_permission_hint") == "restricted":
            raise ControlError("设备报告控制权限受限")
        if snapshot.get("heater_recirculation") != "off" or snapshot.get("heater_boost_enabled") is not False:
            raise ControlError("零冷水或增压开启，或状态不明确")
        if snapshot.get("heater_state") not in ("off", "standby") or snapshot.get("water_heating") is not False:
            raise ControlError("设备正在加热或运行状态未知")
        if snapshot.get("heater_flow_signal") == "nonzero":
            raise ControlError("检测到水流")
        if self.operation == "turn_off":
            return
        if snapshot.get("heater_work_mode_code") not in MODES.values():
            raise ControlError("当前模式未知或未适配")
        if snapshot.get("target_water_temperature") not in (40, 41, 42):
            raise ControlError("当前设定温度超出本版验证范围")
        if self.operation in ("set_temperature", "set_mode") and snapshot["heater_state"] != "standby":
            raise ControlError("调温和切换模式仅允许在待机时进行")
        if self.operation == "set_temperature" and snapshot["heater_work_mode_code"] != MODES["kitchen"]:
            raise ControlError("智感温不支持手动调温")

    def matches(self, snapshot: dict[str, Any]) -> bool:
        if self.operation == "turn_off":
            return snapshot.get("heater_state") == "off"
        if snapshot.get("heater_state") != "standby":
            return False
        if self.operation == "set_temperature":
            return snapshot.get("target_water_temperature") == self.temperature
        if self.operation == "set_mode":
            return snapshot.get("heater_work_mode_code") == MODES[self.mode]
        return True

    def _body(self, uid: int) -> bytes:
        # The original HT520 mode operation also asserts power on. Never
        # combine a temperature change with it, or touch pump/schedule fields.
        if self.operation == "set_temperature":
            fields = [(5, self.temperature)]
        elif self.operation == "set_mode":
            fields = [(2, 1), (3, MODES[self.mode])]
        else:
            fields = [(2, int(self.operation == "turn_on"))]
        return (
            bytes((192, len(fields) + 1))
            + b"".join(bytes((key, 1, value)) for key, value in fields)
            + bytes((255, 8)) + uid.to_bytes(8, "little")
        )
