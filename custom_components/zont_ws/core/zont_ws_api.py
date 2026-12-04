import asyncio
import logging
from contextlib import suppress

import aiohttp

from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from .exceptions import ZontAuthError, ZontWsError, ZontUrlError, ZontInitError
from ..const import (
    WS_TIMEOUT_REQUEST, WS_CONNECT_TIMEOUT, HEARTBEAT, WS_KEY_USER, WS_KEY_AUTH, WS_KEY_IDS,
    WS_KEY_REQUEST_IDS, WS_KEY_ID, WS_KEY_REQUEST_STATE, WS_KEY_CMD,
    WS_KEY_SERVICE_CMD, WS_KEY_PASS, WS_KEY_FAILED, TIMEOUT_RECONNECT,
    INIT_SYS_COMMANDS, WS_KEY_SERVICE_CMD_RESPONSE
)

_LOGGER = logging.getLogger(__name__)


class ZontWsApi:
    def __init__(self,
            hass: HomeAssistant,
            name: str,
            url: str,
            login: str,
            password: str) -> None:
        self._hass = hass
        self.name = name
        self.url = url
        self._host = self.get_ip(url)
        self._login = login
        self._password = password
        self._session = async_get_clientsession(hass)
        self._ws: aiohttp.ClientWebSocketResponse | None = None
        self._lock = asyncio.Lock()
        self.is_connected = False
        self._runner_task = None
        self.auth_failed = False
        self._callbacks = []

    @staticmethod
    def get_ip(url: str) -> str:
        try:
            ip = url.split('/')[2]
        except Exception as err:
            _LOGGER.error(f'The URL is incorrect.')
            raise ZontUrlError
        return ip

    async def connect(self) -> None:
        """Open websocket and authorize."""
        if self.is_connected:
            return

        _LOGGER.debug(f'Connecting to ZONT WS: {self._host}')

        try:
            # aiohttp's WebSocket timeout only limits closing the socket.
            phase = 'WebSocket upgrade'
            async with asyncio.timeout(WS_CONNECT_TIMEOUT):
                self._ws = await self._session.ws_connect(
                    url=self.url, ssl=False, heartbeat=HEARTBEAT,
                    timeout=aiohttp.ClientWSTimeout(ws_close=WS_TIMEOUT_REQUEST),
                )

            phase = 'authorization'
            await self._ws.send_json(
                {
                    WS_KEY_USER: self._login,
                    WS_KEY_PASS: self._password,
                }
            )

            msg = await self._ws.receive(timeout=5)

            if msg.type != aiohttp.WSMsgType.TEXT:
                raise ZontWsError(f'Invalid auth response. Host: {self._host}')

            data = msg.json()
            _LOGGER.debug(f'message from host: {self._host} -> {data}')
            if data.get(WS_KEY_AUTH) in (401, 403):
                raise ZontAuthError(f'ZONT authentication failed! '
                                    f'Host: {self._host}')
            if data.get(WS_KEY_AUTH) != 200:
                raise ZontWsError(f'Unexpected authentication response from {self._host}')

            self.is_connected = True
            _LOGGER.debug(f'ZONT WS connected and authorized. '
                          f'Host: {self._host}')

        except aiohttp.WSServerHandshakeError as err:
            await self.close()
            if err.status in (401, 403):
                raise ZontAuthError('WebSocket authorization denied') from err
            raise ZontWsError(f'WebSocket handshake failed (HTTP {err.status})') from err
        except TimeoutError as err:
            await self.close()
            raise ZontWsError(f'{phase} timed out for {self._host}') from err
        except (aiohttp.ClientConnectionError, OSError) as err:
            await self.close()
            raise ZontWsError(f'Cannot connect to {self._host}: {err}') from err
        except Exception:
            await self.close()
            raise

    async def start(self, on_disconnect, request_states):
        if self._runner_task:
            return
        self._runner_task = asyncio.create_task(self._run(on_disconnect, request_states))

    async def _run(self, on_disconnect, request_states):
        """Main reconnect loop."""
        i = 0
        while True:
            _LOGGER.info(f'Start _run. Loop - {i}')
            i += 1
            try:
                if not self.is_connected:
                    await self.connect()
                    await request_states()
                await self._listen()
            except ZontAuthError:
                self.auth_failed = True
                break
            except Exception as err:
                _LOGGER.warning(f'WS error: {err}')
            finally:
                if self.is_connected:
                    self.is_connected = False
                    on_disconnect()
                await self.close()
            _LOGGER.warning('Reconnecting in %s seconds...', TIMEOUT_RECONNECT)
            await asyncio.sleep(TIMEOUT_RECONNECT)
        _LOGGER.info(f'Finish _run')

    async def _listen(self):
        _LOGGER.debug('WS listener started')
        async for msg in self._ws:
            if msg.type == aiohttp.WSMsgType.TEXT:
                data = msg.json()
                for cb in self._callbacks:
                    await cb(data)
            else:
                break
        _LOGGER.warning('WS listener stopped')

    def add_listener(self, callback):
        self._callbacks.append(callback)

    async def stop(self):
        if self._runner_task:
            self._runner_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._runner_task
            self._runner_task = None
        await self.close()

    async def close(self):
        if self._ws:
            _LOGGER.debug(f'Closing ZONT WS. Host: {self._host}')
            await self._ws.close()
        self.is_connected = False
        self._ws = None
        _LOGGER.debug(f'WS closed. Host: {self._host}')

    async def send_message(self, payload: dict[str, str | int]):
        async with self._lock:
            if not self.is_connected:
                _LOGGER.error(f'WS not connected. Host: {self._host}')
                raise ZontWsError('WS not connected')
            _LOGGER.debug(f'Host: {self._host}. ZONT WS => {payload}')
            await self._ws.send_json(payload)

    async def get_init_data(self) -> dict:
        data = {WS_KEY_SERVICE_CMD_RESPONSE: {},}

        await self.get_ids()
        deadline = asyncio.get_running_loop().time() + 2
        while asyncio.get_running_loop().time() < deadline:
            try:
                msg = await self._ws.receive(timeout=1)
            except asyncio.TimeoutError:
                continue
            if msg.type != aiohttp.WSMsgType.TEXT:
                continue
            control_data = msg.json()
            _LOGGER.debug(f'ZONT WS <= {control_data}')
            if WS_KEY_IDS in control_data:
                _LOGGER.debug(f'Got ids for initialization.')
                data.update(control_data)
        if not data.get(WS_KEY_IDS):
            _LOGGER.error(f'Host: {self._host}. Init failed.')
            raise ZontInitError('Couldn`t get ids.')

        for sys_command in INIT_SYS_COMMANDS:
            await self.send_system_command(sys_command)
        for control_id in data[WS_KEY_IDS]:
            await self.get_state(control_id)

        deadline = asyncio.get_running_loop().time() + 5

        while asyncio.get_running_loop().time() < deadline:
            try:
                msg = await self._ws.receive(timeout=1)
            except asyncio.TimeoutError:
                continue
            if msg.type != aiohttp.WSMsgType.TEXT:
                continue
            control_data = msg.json()
            if WS_KEY_FAILED in control_data:
                continue
            if WS_KEY_ID in control_data:
                data.update({control_data[WS_KEY_ID]: control_data})
                _LOGGER.debug(f'Init data updated by '
                              f'"{control_data[WS_KEY_ID]}: {control_data}"')
            if WS_KEY_SERVICE_CMD_RESPONSE in control_data:
                key, value = control_data[
                    WS_KEY_SERVICE_CMD_RESPONSE].split(':', maxsplit=1)
                data[WS_KEY_SERVICE_CMD_RESPONSE].update({key: value})
            else:
                data.update(control_data)
                _LOGGER.debug(f'Init data updated by {control_data}')
        return data

    async def get_ids(self, obj_type: int = 255):
        """Request list of object IDs."""
        await self.send_message({WS_KEY_REQUEST_IDS: obj_type})

    async def get_state(self, obj_id: int):
        """Request object state."""
        _LOGGER.debug(f'Host: {self._host}. Get state for id: {obj_id}')
        await self.send_message({WS_KEY_ID: obj_id, WS_KEY_REQUEST_STATE: 0,})

    async def send_command(self, obj_id: int, command: int):
        """Send command to object."""
        await self.send_message({WS_KEY_ID: obj_id, WS_KEY_CMD: command})

    async def send_system_command(self, command: str):
        """Send system command."""
        await self.send_message({WS_KEY_SERVICE_CMD: f'{command}?'})
