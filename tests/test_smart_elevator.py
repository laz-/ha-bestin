"""Offline receive-only elevator tests; frames are synthetic protocol fixtures."""

from __future__ import annotations

import asyncio
import contextlib
import importlib.util
import io
from pathlib import Path
import time
import types
from typing import Any
import unittest
from unittest.mock import patch


def load_harness() -> Any:
    spec = importlib.util.spec_from_file_location(
        "rs485_harness", Path(__file__).with_name("test_rs485_regressions.py")
    )
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    with contextlib.redirect_stdout(io.StringIO()):
        try:
            spec.loader.exec_module(module)
        except SystemExit as exc:
            if exc.code:
                raise
    return module


H = load_harness()


def frame(status: int = 0x21, floor: int = 12, lights: int = 1) -> bytes:
    packet = bytearray([2, 0xC1, 18 + lights, 0x13, 9, 26, 12, 14, 12, 0, 0,
                        status, floor, 0, 0, 0, lights] + [0] * lights + [0])
    checksum = 3
    for value in packet[:-1]:
        checksum = ((checksum ^ value) + 1) & 0xFF
    packet[-1] = checksum
    return bytes(packet)


def controller(mode: str = "Smart", hub_id: str = "smart-bus") -> Any:
    ctrl = object.__new__(H.controller.BestinController)
    ctrl.gateway_type = mode
    ctrl.hub_id = hub_id
    ctrl.devices = {}
    ctrl.entity_groups = {}
    ctrl.timestamp = 73
    ctrl.queue = H.controller.AsyncQueue()
    ctrl.add_device_callback = lambda *_: None
    return ctrl


class ElevatorTests(unittest.IsolatedAsyncioTestCase):
    def test_layouts_and_flags(self) -> None:
        parse = H.controller.BestinController.parse_smart_elevator
        for lights in range(5):
            self.assertEqual(parse(frame(lights=lights)),
                             {"floor": "12", "direction": "down", "status": 1})
        for status, direction in ((0x12, "up"), (0x21, "down"), (0x34, "stopped"), (0, None)):
            self.assertEqual(parse(frame(status))["direction"], direction)
        for floor, expected in ((0, "0"), (26, "26"), (0x83, "B3"), (0xFF, None)):
            self.assertEqual(parse(frame(floor=floor))["floor"], expected)
        self.assertEqual(parse(frame(0x3C))["status"], 12)

    def test_malformed_frames(self) -> None:
        packet = frame()
        parse = H.controller.BestinController.parse_smart_elevator
        for length in range(len(packet)):
            self.assertIsNone(parse(packet[:length]))
        for index, value in ((0, 3), (1, 0x28), (2, 18), (3, 0x93), (16, 5), (-1, packet[-1] ^ 1)):
            bad = bytearray(packet)
            bad[index] = value
            self.assertIsNone(parse(bytes(bad)))
        self.assertIsNone(parse(packet + b"\0"))

    def test_dispatch_and_gateway_scoping(self) -> None:
        ctrl = controller("General")
        self.assertTrue(ctrl.handle_device_packet(frame()))
        self.assertEqual(ctrl.timestamp, 73)
        self.assertEqual(len(ctrl.devices), 3)
        self.assertEqual({d.domain for d in ctrl.devices.values()}, {"sensor"})
        other = controller("General", "second-bus")
        other.handle_device_packet(frame())
        self.assertTrue({d.unique_id for d in ctrl.devices.values()}.isdisjoint(
            {d.unique_id for d in other.devices.values()}))
        callbacks: list[bool] = []
        for device in ctrl.devices.values():
            device.add_callback(lambda: callbacks.append(True))
        previous = ctrl.elevator_last_seen
        self.assertTrue(ctrl.handle_device_packet(frame()))
        self.assertGreaterEqual(ctrl.elevator_last_seen, previous)
        self.assertEqual(len(callbacks), 3)
        self.assertFalse(ctrl.handle_device_packet(frame()[:-1]))
        self.assertEqual(ctrl.elevator_raw_status, 0x21)

    def test_sensor_values_and_expiry(self) -> None:
        ctrl = controller()
        self.assertFalse(ctrl.elevator_is_fresh())
        ctrl.handle_device_packet(frame(0x12, 0xFF))
        hub = types.SimpleNamespace(api=ctrl, wp_version="Smart")
        floor = H.sensor.BestinSensor(ctrl.devices["bestin_smartlift_1_floor"], hub)
        self.assertIsNone(floor.native_value)
        self.assertEqual(floor.extra_state_attributes["raw_status"], 0x12)
        self.assertTrue(floor.extra_state_attributes["calling_up"])
        self.assertFalse(floor.extra_state_attributes["calling_down"])
        self.assertIsNotNone(floor.extra_state_attributes["last_seen"])
        self.assertEqual(floor.extra_state_attributes["device_type"], "smartlift:floor")
        with patch.object(H.sensor.BestinDevice, "available", property(lambda _: True), create=True):
            self.assertTrue(floor.available)
            ctrl.elevator_seen = time.monotonic() - 121
            self.assertFalse(floor.available)
            ctrl.handle_device_packet(frame())
            self.assertTrue(floor.available)
        with patch.object(H.sensor.BestinDevice, "available", property(lambda _: False), create=True):
            self.assertFalse(floor.available)

    def test_other_sensor_attributes_stay_unchanged(self) -> None:
        ctrl = controller("General")
        ctrl.set_device("heating_1", {"outside_temp": 2.0}, is_sub=True)
        device = next(iter(ctrl.devices.values()))
        sensor = H.sensor.BestinSensor(device, types.SimpleNamespace(api=ctrl, wp_version="General"))
        self.assertEqual(sensor.extra_state_attributes, {"device_type": "heating:outsidetemp"})

    async def test_no_commands_or_writes(self) -> None:
        ctrl = controller()
        writes: list[bytes] = []

        async def send(packet: bytes, _interval: float) -> None:
            writes.append(packet)

        ctrl.connection = types.SimpleNamespace(is_connected=lambda: True, send=send)
        with self.assertRaises(ValueError):
            await ctrl.send_data(bytearray(frame()))
        with self.assertRaises(ValueError):
            await ctrl.enqueue_command("bestin_light_1_1", True)
        ctrl.gateway_type = "General"
        with self.assertRaises(ValueError):
            await ctrl.enqueue_command("bestin_smartlift_1_floor", True)
        ctrl.handle_device_packet(frame())
        self.assertEqual(writes, [])
        self.assertEqual(await ctrl.queue.size(), 0)

    async def test_receive_only_starts_no_queue_worker(self) -> None:
        ctrl = controller()
        started: list[str] = []

        async def incoming() -> None:
            started.append("incoming")
            await asyncio.Event().wait()

        async def outgoing() -> None:
            started.append("outgoing")

        original_sleep = asyncio.sleep

        async def yield_once(_delay: float) -> None:
            await original_sleep(0)

        ctrl.hass = types.SimpleNamespace(loop=asyncio.get_running_loop())
        ctrl.process_incoming_data = incoming
        ctrl.process_queue_data = outgoing
        with patch.object(H.controller.asyncio, "sleep", yield_once):
            await ctrl.start()
        self.assertEqual(started, ["incoming"])
        self.assertEqual(len(ctrl.tasks), 1)
        await ctrl.stop()
        self.assertEqual(ctrl.tasks, [])

    async def test_framing_fragmentation_and_adjacent_packets(self) -> None:
        cm = H._socket_cm()
        data = b"\xff\x02\xfe\x00" + frame() + frame(0x18, 26, 4)

        async def feed() -> None:
            for value in data:
                cm.reader.feed_data(bytes([value]))
                await asyncio.sleep(0)

        task = asyncio.create_task(feed())
        self.assertEqual(await asyncio.wait_for(cm._receive_socket(), 1), frame())
        self.assertEqual(await asyncio.wait_for(cm._receive_socket(), 1), frame(0x18, 26, 4))
        await task

    def test_explicit_receive_only_overrides_saved_gateway(self) -> None:
        entry = types.SimpleNamespace(data={"receive_only": True, "gateway_mode": ["General", None]})
        hub = H.hub_module.BestinHub(types.SimpleNamespace(), entry)
        self.assertEqual(hub.gateway_mode, ("Smart", None))
        ordinary = H.hub_module.BestinHub(
            types.SimpleNamespace(), types.SimpleNamespace(data={"gateway_mode": ["General", None]}))
        self.assertEqual(ordinary.gateway_mode, ("General", None))


if __name__ == "__main__":
    unittest.main()
