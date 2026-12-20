"""Exercise HT520 transactions against a fake stream. Never contacts the vendor."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from custom_components.robam_roki import heater_mqtt as ht
from custom_components.robam_roki.heater_control import ControlError, PanelIntent, Request, owner_id, panel_state
from custom_components.robam_roki.mqtt import topic_for

APP = "RKDRD000000000000"
GUID = "HT520012345678901"
UID = "1234567890"
DEVICE = {"guid": GUID, "dt": "HT520", "dc": "RRSQ", "deviceSource": 0, "ownerId": UID}


def frame(state=1, mode=1, temperature=41, fault=0, flow=0, auth=3, recirc=0, boost=0):
    pairs = [(1, state), (3, mode), (4, 27), (5, temperature), (15, fault),
             (8, flow), (88, auth), (10, recirc), (13, boost)]
    fields = [bytes([k, 1, v]) for k, v in pairs if v is not None]
    return GUID.encode() + bytes([191, len(fields)]) + b"".join(fields)


@pytest.fixture
def rig(monkeypatch):
    server = ht._StatusClient(APP, GUID)
    server.tls_version = "TLSv1.3"
    server._connected.set()
    server._writer = SimpleNamespace(write=Mock(), drain=AsyncMock())
    api = SimpleNamespace(app_guid=APP, app_guid_is_local=False, user_id=UID,
                          async_get_devices=AsyncMock(return_value=[DEVICE]))
    session = ht.ManualSession()
    session.mqtt = server
    writes = []
    states = []
    replies = []

    def receive(packet):
        assert packet[0] == 0x30 and packet[1] == len(packet) - 2
        size = int.from_bytes(packet[2:4], "big")
        assert packet[4:4+size] == topic_for(GUID).encode()
        payload = packet[4+size:]
        assert payload[:17] == APP.encode()
        if payload[17:] == bytes([190, 0]):
            fresh = replies.pop(0)
            if fresh:
                server.on_message(server.inbox, fresh)
        else:
            writes.append(payload[17:])

    server._writer.write.side_effect = receive
    monkeypatch.setattr(ht, "TIMEOUT", 0.05)
    monkeypatch.setattr(ht, "asyncio", SimpleNamespace(
        get_running_loop=asyncio.get_running_loop, sleep=AsyncMock(),
        timeout=asyncio.timeout, timeout_at=asyncio.timeout_at, wait_for=asyncio.wait_for,
    ))

    async def call(request, *frames, execute=True, confirmed=True, enabled=True, intent=None):
        replies.extend(frames)
        return await session.run(api, GUID, request, execute=execute, confirmed=confirmed,
                                 enabled=lambda: enabled, report=states.append, intent=intent)

    return SimpleNamespace(call=call, states=states, server=server, api=api,
                           session=session, writes=writes)


@pytest.mark.parametrize(("request_data", "before", "after", "expected"), [
    (Request("turn_on"), frame(state=0), frame(), [192, 2, 2, 1, 1]),
    (Request("turn_off"), frame(), frame(state=0), [192, 2, 2, 1, 0]),
    (Request("set_temperature", 40), frame(), frame(temperature=40), [192, 2, 5, 1, 40]),
    (Request("set_temperature", 42), frame(), frame(temperature=42), [192, 2, 5, 1, 42]),
    (Request("set_mode", mode="smart"), frame(), frame(mode=0), [192, 3, 2, 1, 1, 3, 1, 0]),
    (Request("set_mode", mode="kitchen"), frame(mode=0), frame(), [192, 3, 2, 1, 1, 3, 1, 1]),
])
async def test_verified_single_write(rig, request_data, before, after, expected):
    result = await rig.call(request_data, before, after)
    assert result["sent"] and result["result"] == "observed_target"
    assert rig.writes == [bytes([*expected, 255, 8, 210, 2, 150, 73, 0, 0, 0, 0])]
    assert len(rig.states) == 2
    assert rig.states[-1]["samples"] == 2
    assert not rig.session.blocked
    with pytest.raises(ControlError):
        await rig.call(request_data, before, after)
    assert len(rig.writes) == 1


@pytest.mark.parametrize("options", [
    ("raw",), ("turn_on", 41), ("turn_off", None, "smart"), ("set_temperature", True),
    ("set_temperature", 41.0), ("set_temperature", 39), ("set_temperature", 43),
    ("set_temperature", 41, "smart"), ("set_mode", None, "bathtub"), ("set_mode",),
    ("boost",), ("recirculation",), ("toggle",),
])
def test_disallow_other_operations(options):
    with pytest.raises(ControlError):
        Request(*options)


@pytest.mark.parametrize("before", [
    frame(state=0), frame(state=2), frame(mode=0), frame(mode=4), frame(mode=None),
    frame(fault=7), frame(fault=None), frame(fault=255), frame(flow=3),
    frame(recirc=1), frame(recirc=2), frame(recirc=None), frame(auth=1),
    frame(boost=1), frame(boost=None), frame(temperature=49), frame(auth=255),
    frame(flow=255), None,
])
async def test_unsafe_temperature_rejected(rig, before):
    with pytest.raises(ControlError):
        await rig.call(Request("set_temperature", 40), before)
    assert not rig.writes


@pytest.mark.parametrize("change", ["expiry", "different_device", "temperature", "mode", "unchanged"])
async def test_panel_rechecks_fresh_data_before_writing(rig, change):
    state = ht.decode(GUID, frame())
    state["samples"] = 45
    state["outlet_water_temperature"] = 22
    expires = asyncio.get_running_loop().time() + (-1 if change == "expiry" else 30)
    intent = PanelIntent("other" if change == "different_device" else GUID,
                             "admin", panel_state(state), expires)
    before = frame(temperature=42 if change == "temperature" else 41,
                   mode=0 if change == "mode" else 1)
    if change == "unchanged":
        assert (await rig.call(Request("turn_off"), before, frame(state=0), confirmed=False, intent=intent))["sent"]
        assert len(rig.writes) == 1
    else:
        with pytest.raises(ControlError):
            await rig.call(Request("turn_off"), before, intent=intent)
        assert not rig.writes


@pytest.mark.parametrize("flow", [None, 3, 255])
@pytest.mark.parametrize("op", [Request("turn_on"), Request("turn_off"),
                                Request("set_mode", mode="smart"), Request("set_temperature", 42)])
async def test_panel_unusable_flow_never_writes(rig, op, flow):
    state = 0 if op.operation == "turn_on" else 1
    before = ht.decode(GUID, frame(state=state))
    intent = PanelIntent(GUID, "admin", panel_state(before), asyncio.get_running_loop().time() + 10)
    with pytest.raises(ControlError):
        await rig.call(op, frame(state=state, flow=flow), intent=intent, confirmed=False)
    assert not rig.writes


@pytest.mark.parametrize("op,before,after", [
    (Request("turn_on"), frame(state=0), frame()),
    (Request("turn_off"), frame(), frame(state=0)),
    (Request("set_temperature", 42), frame(), frame(temperature=42)),
    (Request("set_mode", mode="smart"), frame(), frame(mode=0)),
])
async def test_panel_direct_action_needs_no_confirmation(rig, op, before, after):
    intent = PanelIntent(GUID, "admin", panel_state(ht.decode(GUID, before)),
                         asyncio.get_running_loop().time() + 10)
    result = await rig.call(op, before, after, confirmed=False, intent=intent)
    assert result["sent"] and len(rig.writes) == 1


async def test_mode_never_wakes_heater(rig):
    with pytest.raises(ControlError):
        await rig.call(Request("set_mode", mode="smart"), frame(state=0))
    assert not rig.writes


async def test_preview_and_idempotence(rig):
    result = await rig.call(Request("turn_on"), frame(state=0, flow=None),
                            execute=False, enabled=False, confirmed=False)
    assert result == {"sent": False, "result": "preview", "state": "off",
                      "enabled": False, "flow": "unknown"}
    result = await rig.call(Request("turn_off"), frame(state=0))
    assert result["result"] == "already_at_target"
    assert not rig.writes


@pytest.mark.parametrize("change", [
    {"dt": "HT520A"}, {"dc": "other"}, {"deviceSource": 1}, {"guid": "other"},
    {"ownerId": None}, {"ownerId": "1234567891"},
])
def test_binding_required(change):
    with pytest.raises(ControlError):
        owner_id([{**DEVICE, **change}], GUID, UID)


@pytest.mark.parametrize("problem", ["no_opt_in", "no_confirmation", "identity", "tls",
                                    "wrong_port", "disconnected", "local", "busy", "reconnected"])
async def test_preconditions(rig, problem):
    if problem == "identity":
        rig.api.app_guid = GUID
    if problem == "tls":
        rig.server.tls_version = None
    if problem == "wrong_port":
        rig.server.port = 1883
    if problem == "disconnected":
        rig.server._connected.clear()
    if problem == "local":
        rig.api.app_guid_is_local = True
    if problem == "busy":
        await rig.session.lock.acquire()
    if problem == "reconnected":
        rig.server._writer.drain.side_effect = lambda: setattr(rig.server, "_writer", None)
    with pytest.raises(ControlError):
        await rig.call(Request("turn_off"), frame(), enabled=problem != "no_opt_in",
                       confirmed=problem != "no_confirmation")
    assert not rig.writes


@pytest.mark.parametrize("after", [(None,), (frame(), frame()), (frame(fault=7),)])
async def test_uncertain_result_locks_and_does_not_retry(rig, after):
    with pytest.raises(ControlError, match="未确认"):
        await rig.call(Request("turn_off"), frame(), *after)
    assert rig.session.blocked
    with pytest.raises(ControlError):
        await rig.call(Request("turn_off"), frame())
    assert len(rig.writes) == 1
    assert rig.states[-1].get("heater_state") != "off"


async def test_fault_latches_even_after_zero(rig):
    with pytest.raises(ControlError):
        await rig.call(Request("turn_on"), frame(state=0, fault=7))
    assert rig.session.blocked
    with pytest.raises(ControlError):
        await rig.call(Request("turn_on"), frame(state=0, fault=0))
    assert not rig.writes


async def test_missing_flow_cannot_be_used_as_confirmation(rig):
    with pytest.raises(ControlError):
        await rig.call(Request("turn_on"), frame(state=0, flow=None), confirmed=False)
    assert not rig.writes


async def test_after_write_disconnect_never_replays(rig):
    writer = rig.server._writer
    writer.drain.side_effect = [None, ConnectionError()]
    with pytest.raises(ControlError, match="未确认"):
        await rig.call(Request("turn_off"), frame())
    assert rig.session.blocked and len(rig.writes) == 1


async def test_preflight_failure_has_no_side_effects(rig):
    rig.api.async_get_devices.side_effect = TimeoutError()
    with pytest.raises(ControlError, match="预检失败"):
        await rig.call(Request("turn_off"), frame())
    assert not rig.session.blocked and not rig.writes


async def test_second_observation_is_a_read_only(rig):
    result = await rig.call(Request("turn_off"), frame(), frame(), frame(state=0))
    assert result["state"] == "off"
    assert len(rig.writes) == 1 and len(rig.states) == 3


async def test_reload_during_preflight_prevents_write(rig):
    rig.server._writer.drain.side_effect = lambda: setattr(rig.session, "mqtt", None)
    with pytest.raises(ControlError):
        await rig.call(Request("turn_off"), frame())
    assert not rig.writes
