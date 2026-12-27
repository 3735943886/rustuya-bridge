"""`pyrustuyabridge.scan()`: a one-shot LAN scan that needs no server or broker.

Announcements go to the loopback broadcast address, as a device's own beacon
does on a LAN, so every open discovery socket on the host gets a copy.
"""
import asyncio
import contextlib
import socket
import threading

import pytest
import tinytuya
import tuyamock
from tinytuya.core import command_types as CT
from tinytuya.core import header as H
from tinytuya.core.message_helper import TuyaMessage, pack_message

import pyrustuyabridge
from conftest import loopback_ips


@contextlib.contextmanager
def announcing(dev_id, ip):
    """Broadcast `dev_id`'s announcement from `ip` until the block exits."""
    config = tuyamock.MockDevice(local_key="thisisarealkey00", version="3.4", host=ip,
                                 gw_id=dev_id, discovery=False).config
    msg = TuyaMessage(1, CT.UDP_NEW, 0, config.discovery_payload(ip=ip), 0, True,
                      H.PREFIX_6699_VALUE, True)
    packet = pack_message(msg, hmac_key=tinytuya.udpkey)
    stop = threading.Event()

    def send():
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
            s.bind((ip, 0))
            while not stop.wait(0.2):
                s.sendto(packet, ("127.255.255.255", 6667))

    t = threading.Thread(target=send, daemon=True)
    t.start()
    try:
        yield
    finally:
        stop.set()
        t.join()


async def _scan(window_secs):
    return await pyrustuyabridge.scan(window_secs=window_secs)


def _find(found, dev_id):
    return [d for d in found if d["id"] == dev_id]


def _assert_repeated_scans_find(dev_id, ip):
    with announcing(dev_id, ip):
        # Twice: each scan must stand alone, not report only what is new.
        for _ in range(2):
            (dev,) = _find(asyncio.run(_scan(1.5)), dev_id)
            assert dev["ip"] == ip
            assert dev["version"] == "3.4"


def test_scan_without_server_or_broker():
    _assert_repeated_scans_find("ebscanalone000000001", loopback_ips(1, start=120)[0])


def test_scan_while_a_bridge_is_running(bridge):
    h = bridge()
    _assert_repeated_scans_find("ebscanbeside00000001", loopback_ips(1, start=121)[0])
    assert h.thread.is_alive()


def test_event_loop_runs_during_a_scan():
    async def main():
        task = asyncio.ensure_future(_scan(1.0))
        ticks = 0
        while not task.done():
            await asyncio.sleep(0.05)
            ticks += 1
        await task
        return ticks

    assert asyncio.run(main()) >= 5


def test_cancelled_scan_does_not_block_the_next():
    async def main():
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(_scan(3600), 0.3)
        return await _scan(0.2)

    assert isinstance(asyncio.run(main()), list)


@pytest.mark.parametrize("window", [-1, float("nan"), float("inf"), 3601])
def test_window_out_of_range_is_rejected(window):
    with pytest.raises(ValueError):
        pyrustuyabridge.scan(window_secs=window)
