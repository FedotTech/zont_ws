import random
import logging
from datetime import timedelta

from aiohttp import ClientConnectionError
from homeassistant.config_entries import ConfigEntry
from homeassistant.exceptions import ConfigEntryAuthFailed, ConfigEntryNotReady
from homeassistant.core import HomeAssistant
from homeassistant.helpers.device_registry import DeviceInfo
from homeassistant.helpers.entity_registry import async_get
from homeassistant.helpers.update_coordinator import (
    DataUpdateCoordinator, UpdateFailed
)
from .const import (
    DOMAIN, PLATFORMS, MANUFACTURER, ENTRIES, TIME_UPDATE, CONFIGURATION_URL,
    CURRENT_ENTITY_IDS, WS_KEY_TYPE, ZontType, MODE_BOILER_NAMES, WS_KEY_NAME,
    WS_KEY_SERVICE_CMD_RESPONSE, WS_KEY_ID, WS_KEY_CMD_RESPONSE, WS_KEY_IDS,
    ZontSysCommand, RESP_NO_DATA, TIME_UPDATE_DISCONNECT,
)
from .core.exceptions import ZontAuthError, ZontWsError
from .core.zont_data import ZontDeviceInfo
from .core.zont_ws_api import ZontWsApi

_LOGGER = logging.getLogger(__name__)


def remove_entity(hass: HomeAssistant, current_entries_id: list,
                  config_entry: ConfigEntry, advertised_ids):
    """Удаление неиспользуемых сущностей"""
    entity_registry = async_get(hass)
    remove_entities = []
    for entity_id, entity in entity_registry.entities.items():
        if entity.config_entry_id == config_entry.entry_id:
            object_id = entity.unique_id.removeprefix(config_entry.entry_id).partition('-')[0]
            if (entity.unique_id not in current_entries_id and object_id.isdecimal()
                    and int(object_id) not in advertised_ids):
                remove_entities.append(entity_id)
    for entity_id in remove_entities:
        entity_registry.async_remove(entity_id)
        _LOGGER.info(f'Outdated entity deleted {entity_id}')


async def async_setup_entry(
        hass: HomeAssistant, config_entry: ConfigEntry) -> bool:
    _LOGGER.debug('async_setup_entry start')
    config_entry.async_on_unload(
        config_entry.add_update_listener(update_listener)
    )
    entry_id = config_entry.entry_id
    name = config_entry.data.get('name')
    url = config_entry.data.get('url')
    login = config_entry.data.get('login')
    password = config_entry.data.get('password')
    zont_ws_api = ZontWsApi(hass, name, url, login, password)

    coordinator = ZontCoordinator(hass, zont_ws_api)

    try:
        service_types = {'gsm_level': ZontSysCommand.GSM_INFO,
                         'wifi_level': ZontSysCommand.WIFI_INFO,
                         'voltage_plc': ZontSysCommand.VOLTAGE,
                         'LAN-info': ZontSysCommand.NETWORK_INFO,
                         'server-info': ZontSysCommand.SERVER_INFO}
        service_prefix = f'{entry_id}{WS_KEY_SERVICE_CMD_RESPONSE}-'
        required_services = {
            service_types[suffix] for entity in async_get(hass).entities.values()
            if entity.config_entry_id == entry_id and entity.unique_id.startswith(service_prefix)
            and (suffix := entity.unique_id[len(service_prefix):]) in service_types
        }
        await coordinator.init_device(required_services)
        await coordinator.async_config_entry_first_refresh()
    except BaseException:
        # A failed or cancelled setup must release the controller's WS slot.
        await zont_ws_api.close()
        raise
    await zont_ws_api.start(coordinator.on_disconnect, coordinator.request_states)

    hass.data.setdefault(DOMAIN, {})
    hass.data[DOMAIN].setdefault(ENTRIES, {})
    hass.data[DOMAIN].setdefault(CURRENT_ENTITY_IDS, {})
    hass.data[DOMAIN][CURRENT_ENTITY_IDS][entry_id] = []
    hass.data[DOMAIN][ENTRIES][entry_id] = coordinator

    await hass.config_entries.async_forward_entry_setups(
        config_entry, PLATFORMS
    )
    current_entries_id = hass.data[DOMAIN][CURRENT_ENTITY_IDS][entry_id]
    remove_entity(hass, current_entries_id, config_entry, set(coordinator.data[WS_KEY_IDS]))
    _LOGGER.debug(f'The unique ID of the current device entities {name}:'
                  f' {current_entries_id}')
    _LOGGER.debug(f'Number of relevant entities: '
                  f'{len(current_entries_id)}')
    return True


async def update_listener(hass, entry):
    """Вызывается при изменении настроек интеграции."""
    _LOGGER.info(f'Restarting integration for entry_id: {entry.entry_id})')
    await hass.config_entries.async_reload(entry.entry_id)

async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry):
    """Unload a config entry."""
    entry_id = entry.entry_id
    _LOGGER.info(f'Unloading the zont_ws integration: {entry_id}')
    try:
        coordinator: ZontCoordinator = hass.data[DOMAIN][ENTRIES][entry_id]
        await coordinator.zont_ws_api.stop()
        unload_ok = await hass.config_entries.async_unload_platforms(
            entry, PLATFORMS
        )
        hass.data[DOMAIN][ENTRIES].pop(entry_id)

        return unload_ok
    except Exception as e:
        _LOGGER.error(f'Error uploading the integration: {e}')
        return False


class ZontCoordinator(DataUpdateCoordinator):
    """Координатор для общего обновления данных"""

    _count_connect: int = 0

    def __init__(self, hass, zont_ws_api):
        super().__init__(
            hass,
            _LOGGER,
            name="ZONT Local",
            update_interval=timedelta(seconds=TIME_UPDATE),
        )
        self.zont_ws_api: ZontWsApi = zont_ws_api
        self.zont_info: ZontDeviceInfo = ZontDeviceInfo()
        self.ids_for_update = []
        self.sys_for_update = []
        self.stale_ids = set()
        self.data = {WS_KEY_SERVICE_CMD_RESPONSE: {},}

    async def _on_ws_message(self, message):
        _LOGGER.debug(f'{self.zont_ws_api.url}. ZONT Message <= {message}')

        if WS_KEY_CMD_RESPONSE in message:
            return
        if WS_KEY_ID in message:
            self.stale_ids.discard(message[WS_KEY_ID])
            self.data.update({message[WS_KEY_ID]: message})
        elif WS_KEY_SERVICE_CMD_RESPONSE in message:
            key, value = message[
                WS_KEY_SERVICE_CMD_RESPONSE].split(':', maxsplit=1)
            if value == RESP_NO_DATA:
                return
            self.data[WS_KEY_SERVICE_CMD_RESPONSE].update({key: value})
        else:
            self.data.update(message)
        self.async_set_updated_data(self.data)

    def get_devices_info(self):
        _system = self.data[WS_KEY_SERVICE_CMD_RESPONSE]
        zont_info = _system.get(ZontSysCommand.DEVICE_INFO)
        serial_number = _system.get(ZontSysCommand.SERIAL_NUMBER)
        if zont_info:
            (self.zont_info.model,
             self.zont_info.hardware,
             self.zont_info.software) = zont_info.split(' ')

        device_info = DeviceInfo(**{
            "identifiers": {(DOMAIN, self.zont_ws_api.name)},
            "name": self.zont_ws_api.name,
            "sw_version": self.zont_info.software,
            "hw_version": self.zont_info.hardware,
            "configuration_url": CONFIGURATION_URL,
            "model": self.zont_info.model,
            "manufacturer": MANUFACTURER,
            "serial_number": serial_number,
        })
        return device_info

    @staticmethod
    def check_mode(state_control: dict) -> bool:
        if state_control.get(WS_KEY_TYPE) == ZontType.MODE:
            for tag in MODE_BOILER_NAMES:
                name: str = state_control.get(WS_KEY_NAME)
                if not name:
                    return False
                if tag in name.lower():
                    return False
        return True

    async def init_device(self, required_services):
        _LOGGER.info(f'Controller is initializing... '
                      f'(name: {self.zont_ws_api.name})')
        try:
            await self.zont_ws_api.connect()
            self.data = await self.zont_ws_api.get_init_data(required_services)
        except ZontAuthError as err:
            raise ConfigEntryAuthFailed("Controller rejected the credentials") from err
        except (ZontWsError, ClientConnectionError, OSError) as err:
            raise ConfigEntryNotReady(f"Cannot initialize ZONT: {err}") from err
        self.zont_ws_api.add_listener(self._on_ws_message)
        _LOGGER.info('Controller initialized successfully (name: %s)', self.zont_ws_api.name)

    def on_disconnect(self):
        self.stale_ids.update(self.ids_for_update)
        self.async_update_listeners()

    async def request_states(self):
        for control_id in dict.fromkeys(self.ids_for_update):
            await self.zont_ws_api.get_state(control_id)
        for sys_command in dict.fromkeys(self.sys_for_update):
            await self.zont_ws_api.send_system_command(sys_command)

    async def _async_update_data(self):
        """Fetch the latest data from the source."""
        _LOGGER.info(f'Start polling the controller.')
        if self.zont_ws_api.auth_failed:
            raise ConfigEntryAuthFailed("Controller rejected the credentials")
        if not self.zont_ws_api.is_connected:
            self.update_interval = timedelta(seconds=TIME_UPDATE_DISCONNECT)
            raise UpdateFailed(f'Connection to the controller is lost '
                               f'({self.zont_ws_api.url})')
        else:
            self.update_interval = timedelta(seconds=TIME_UPDATE)
        _LOGGER.debug(f"Coordinator's update time: "
                      f"{self.update_interval} seconds")
        try:
            await self.request_states()
            _LOGGER.info(f'Finish polling the controller.')
            return self.data
        except ZontWsError:
            _LOGGER.warning(f'Waiting connect to zont ({self.zont_ws_api.url})...')
            raise UpdateFailed(f'Connection to the controller is lost ({self.zont_ws_api.url})')
