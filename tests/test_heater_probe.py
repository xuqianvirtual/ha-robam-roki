"""Exercise the one-shot check against a fake MQTT stream, never a broker."""

import asyncio
import os
import ssl
import time

import pytest

from custom_components.robam_roki import heater_probe as probe
from custom_components.robam_roki.mqtt import RokiMqttError, topic_for

GUID = "HT520000000000000"
APP = "RKDRD000000000000"


def test_one_time_request(tmp_path):
    path = tmp_path / probe.MARKER
    assert not probe.consume_request(path)
    path.write_bytes(b"no")
    assert not probe.consume_request(path)
    path.write_bytes(b"broadcast-only-90s")
    old = time.time() - 310
    os.utime(path, (old, old))
    assert not probe.consume_request(path)
    path.touch()
    assert probe.consume_request(path)
    assert not probe.consume_request(path)
    path.write_bytes(b"broadcast-only-90s")
    assert not probe.consume_request(path)


def test_only_one_ht520():
    device = {"dt": "HT520", "dc": "RRSQ", "deviceSource": 0}
    assert probe.eligible([device])
    assert not probe.eligible([device, device])
    assert not probe.eligible([dict(device, deviceSource=1)])
    assert not probe.eligible([dict(device, dt="other")])


class Writer:
    def get_extra_info(self, name):
        assert name == "ssl_object"
        return self

    def version(self):
        return "TLSv1.3"

    def __init__(self):
        self.packets = []
        self.closed = False

    def write(self, packet):
        self.packets.append(packet)

    async def drain(self):
        pass

    def close(self):
        self.closed = True

    async def wait_closed(self):
        pass


def message(topic, source):
    body = len(topic).to_bytes(2) + topic.encode() + source.encode() + b"\x83secret"
    return bytes((48, len(body))) + body


@pytest.mark.parametrize("grant", [0, 128])
async def test_subscription_and_close(monkeypatch, caplog, grant):
    writer = Writer()
    topic = topic_for(GUID, broadcast=True)

    async def connect(host, port, **options):
        assert host == options["server_hostname"] == "mqtt.myroki.com"
        assert port == 8883
        assert options["ssl"].verify_mode == ssl.CERT_REQUIRED
        assert options["ssl"].check_hostname
        stream = asyncio.StreamReader()
        stream.feed_data(bytes((32, 2, 0, 0, 144, 3, 0, 1, grant)))
        stream.feed_data(message(topic, GUID))
        stream.feed_data(message(topic_for(GUID), GUID))
        stream.feed_data(message(topic, APP))
        return stream, writer

    monkeypatch.setattr(asyncio, "open_connection", connect)
    monkeypatch.setattr(probe, "WINDOW_SECONDS", 0.03)
    client = probe.BroadcastProbe(APP)
    await client.listen(GUID)
    assert writer.closed and client.on_message is None
    assert [p[0] >> 4 for p in writer.packets] == [1, 8]
    assert writer.packets[1][4:] == len(topic).to_bytes(2) + topic.encode() + bytes([0])
    assert APP not in caplog.text and GUID not in caplog.text and "secret" not in caplog.text
    if grant:
        assert "subscription_not_granted" in caplog.text
        assert "broadcasts=0" in caplog.text
    else:
        assert "result=complete" in caplog.text
        assert "closed=1 broadcasts=2 from_device=1" in caplog.text
        assert "(131, 6): 1" in caplog.text
    with pytest.raises(RokiMqttError):
        await client.async_publish(topic, b"")


async def test_interrupted_and_invalid_identifier(monkeypatch, caplog):
    writer = Writer()
    connected = asyncio.Event()

    async def connect(*args, **kwargs):
        connected.set()
        return asyncio.StreamReader(), writer

    monkeypatch.setattr(asyncio, "open_connection", connect)
    client = probe.BroadcastProbe(APP)
    await client.listen(GUID[:-1] + "#")
    assert not connected.is_set()
    task = asyncio.create_task(client.listen(GUID))
    await asyncio.wait_for(connected.wait(), timeout=1)
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert writer.closed
    assert "result=cancelled" in caplog.text
