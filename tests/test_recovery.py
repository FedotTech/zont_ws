"""Run with python tests/test_recovery.py in a Home Assistant Core environment."""
import asyncio
import logging
import socket
import sys
import tempfile
import unittest
from pathlib import Path
from types import MappingProxyType
from unittest.mock import patch

from aiohttp import web
from homeassistant import bootstrap, loader
from homeassistant.config_entries import ConfigEntry, ConfigEntryState
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry
from zeroconf import IPVersion


async def wait_for(check, seconds=45):
    async with asyncio.timeout(seconds):
        while not check():
            await asyncio.sleep(0.1)


class RecoveryTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        config = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (config / "custom_components").symlink_to(
            Path(__file__).resolve().parents[1] / "custom_components",
            target_is_directory=True,
        )
        self.hass = HomeAssistant(str(config))
        # The controller is addressed directly. A loopback-only test environment
        # has no multicast interface for the manifest's zeroconf dependency.
        self.enterContext(patch("homeassistant.components.zeroconf._async_get_zc_args",
                                return_value={"interfaces": ["127.0.0.1"],
                                              "ip_version": IPVersion.V4Only}))
        self.enterContext(patch("homeassistant.components.zeroconf.async_setup",
                                return_value=True))
        sys.modules.pop("custom_components", None)
        loader.async_setup(self.hass)
        self.hass.config.skip_pip = True
        self.assertIsNotNone(await bootstrap.async_from_config_dict(
            {"homeassistant": {"time_zone": "UTC", "unit_system": "metric",
                               "latitude": 0, "longitude": 0, "elevation": 0}},
            self.hass,
        ))
        await self.hass.async_start()
        self.addAsyncCleanup(self.hass.async_stop, force=True)
        self.sock = self.enterContext(socket.socket())
        self.sock.bind(("127.0.0.1", 0))
        self.attempts = 0
        self.allowed = True
        self.connection = None
        self.sample = {"id": 1, "type": 1, "name": "Probe", "t": 20}
        self.leak = {"id": 2, "type": 8, "stype": 10, "name": "Leak",
                     "a": 1, "trig": 0, "b": 30, "r": 40}
        self.hold_upgrade = None
        self.hold_leak = False
        self.relay = {"id": 4, "type": 14, "name": "Boiler relay", "s": 0}
        self.hold_relay = False
        app = web.Application()
        app.router.add_get("/ws", self.controller)
        self.server = web.AppRunner(app)
        await self.server.setup()
        self.addAsyncCleanup(self.server.cleanup)
        self.entry = ConfigEntry(
            version=1, minor_version=1, domain="zont_ws", title="Fixture",
            source="user", unique_id=None, options={}, subentries_data=(),
            discovery_keys=MappingProxyType({}),
            data={"name": "Fixture", "url": f"http://127.0.0.1:{self.sock.getsockname()[1]}/ws",
                  "login": "fixture", "password": "fixture"},
        )

    async def controller(self, request):
        if self.hold_upgrade is not None:
            stalled = self.hold_upgrade
            self.hold_upgrade = None
            await stalled.wait()
            return web.Response(status=503)
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        await ws.receive_json()
        self.attempts += 1
        await ws.send_json({"auth": 200 if self.allowed else 401})
        if self.allowed:
            self.connection = ws
            async for message in ws:
                cmd = message.json()
                if "req_ids" in cmd:
                    await ws.send_json({"ids": [1, 2, 3, 4]})
                elif "scmd" in cmd:
                    await ws.send_json({"scmdres": cmd["scmd"].removesuffix("?") + ":!"})
                elif "req_state" in cmd:
                    if cmd["id"] == 1:
                        await ws.send_json(self.sample)
                    elif cmd["id"] == 3:
                        await ws.send_json({"id": 3, "req_state": 0, "failed": 1})
                    elif cmd["id"] == 4:
                        if not self.hold_relay:
                            await ws.send_json(self.relay)
                    elif not self.hold_leak:
                        await ws.send_json(self.leak)
        await ws.close()
        return ws

    async def start_controller(self):
        await web.SockSite(self.server, self.sock).start()

    async def test_delayed_start_then_connection_loss(self):
        await self.hass.config_entries.async_add(self.entry)
        self.assertEqual(self.entry.state, ConfigEntryState.SETUP_RETRY)
        await self.start_controller()
        await wait_for(lambda: self.entry.state == ConfigEntryState.LOADED)
        entities = self.hass.states.async_all("sensor")
        probe, = [e for e in entities if "probe" in e.entity_id]
        self.assertEqual(float(probe.state), 20)
        self.sample["t"] = 21
        self.hold_leak = True
        leak, = [e.entity_id for e in self.hass.states.async_all("binary_sensor")
                 if "leak" in e.entity_id]
        self.assertEqual(self.hass.states.get(leak).state, "off")
        relay, = [e.entity_id for e in self.hass.states.async_all("binary_sensor")
                  if "boiler_relay" in e.entity_id]
        self.assertEqual(self.hass.states.get(relay).state, "off")
        self.assertFalse(any("boiler_relay" in e.entity_id
                             for e in self.hass.states.async_all("switch")))
        for value, expected in ((1, "on"), (None, "unavailable"), (0, "off")):
            self.relay["s"] = value
            await self.connection.send_json(self.relay)
            await wait_for(lambda: self.hass.states.get(relay).state == expected)
        self.hold_relay = True
        # TCP accepts but one HTTP Upgrade never responds.
        stalled = self.hold_upgrade = asyncio.Event()
        self.addCleanup(stalled.set)
        await self.connection.close()
        await wait_for(lambda: self.hass.states.get(leak).state == "unavailable", seconds=3)
        self.assertEqual(self.hass.states.get(relay).state, "unavailable")
        await wait_for(lambda: self.attempts == 2)
        await wait_for(lambda: self.hass.states.get(probe.entity_id).state in ("21", "21.0"))
        self.assertEqual(self.hass.states.get(leak).state, "unavailable")
        self.assertEqual(self.hass.states.get(relay).state, "unavailable")
        self.hold_relay = False
        self.relay["s"] = 1
        await self.connection.send_json(self.relay)
        await wait_for(lambda: self.hass.states.get(relay).state == "on")
        await self.connection.send_json({**self.leak, "trig": 1})
        await wait_for(lambda: self.hass.states.get(leak).state == "on")
        stalled.set()

        # If credentials are revoked during a later reconnect, stop attempting logins.
        self.allowed = False
        await self.connection.close()
        await wait_for(lambda: self.attempts == 3)
        await asyncio.sleep(6)
        self.assertEqual(self.attempts, 3)
        self.assertTrue(await self.hass.config_entries.async_unload(self.entry.entry_id))

    async def test_denied_at_start_and_reauthentication(self):
        self.allowed = False
        await self.start_controller()
        await self.hass.config_entries.async_add(self.entry)
        self.assertEqual(self.entry.state, ConfigEntryState.SETUP_ERROR)
        await wait_for(lambda: self.hass.config_entries.flow.async_progress_by_handler("zont_ws"))
        await asyncio.sleep(6)
        self.assertEqual(self.attempts, 1)
        flow, = self.hass.config_entries.flow.async_progress_by_handler("zont_ws")
        self.assertEqual(flow["step_id"], "reauth_confirm")
        self.allowed = True
        await self.hass.config_entries.flow.async_configure(
            flow["flow_id"], {"login": "updated", "password": "fixture"}
        )
        await wait_for(lambda: self.entry.state == ConfigEntryState.LOADED)
        self.assertEqual(self.entry.data["login"], "updated")
        self.assertTrue(await self.hass.config_entries.async_unload(self.entry.entry_id))

    async def test_partial_inventory_preserves_registry_and_retries(self):
        await self.start_controller()
        await self.hass.config_entries.async_add(self.entry)
        self.assertEqual(self.entry.state, ConfigEntryState.LOADED)
        registry = entity_registry.async_get(self.hass)
        def ids():
            return {r.entity_id: r.id for r in registry.entities.values()
                    if r.config_entry_id == self.entry.entry_id}

        before = ids()
        self.assertTrue(any("leak" in entity for entity in before))
        self.hold_leak = True
        await self.hass.config_entries.async_reload(self.entry.entry_id)
        self.assertEqual(self.entry.state, ConfigEntryState.SETUP_RETRY)
        self.assertEqual(ids(), before)
        self.hold_leak = False
        await wait_for(lambda: self.entry.state == ConfigEntryState.LOADED)
        self.assertEqual(ids(), before)
        self.assertTrue(await self.hass.config_entries.async_unload(self.entry.entry_id))


if __name__ == "__main__":
    logging.basicConfig(level=logging.WARNING)
    unittest.main(verbosity=2)
