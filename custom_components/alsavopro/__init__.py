"""Alsavo Pro pool heat pump integration."""
import logging
from datetime import timedelta
from pathlib import Path

from homeassistant.helpers.entity import DeviceInfo
from homeassistant.helpers.update_coordinator import (
    DataUpdateCoordinator,
    UpdateFailed,
)

from homeassistant.const import (
    CONF_PASSWORD,
    CONF_IP_ADDRESS,
    CONF_PORT,
    CONF_NAME,
    EVENT_HOMEASSISTANT_STOP,
)

from .AlsavoPyCtrl import AlsavoPro
from .const import (
    DOMAIN,
    SERIAL_NO,
)

_LOGGER = logging.getLogger(__name__)


async def async_setup(hass, config):
    """Register the bundled thermostat feature when the frontend is enabled."""
    if "frontend" not in hass.config.components:
        return True

    from homeassistant.components.frontend import add_extra_js_url

    url = "/alsavopro/alsavopro-status-feature.js"
    path = str(Path(__file__).with_name("alsavopro-status-feature.js"))
    if hasattr(hass.http, "async_register_static_paths"):
        from homeassistant.components.http import StaticPathConfig

        await hass.http.async_register_static_paths([StaticPathConfig(url, path, False)])
    else:
        hass.http.register_static_path(url, path, cache_headers=False)
    add_extra_js_url(hass, url)
    return True


async def async_setup_entry(hass, entry):
    """Set up the Alsavo Pro heater."""
    name = entry.data.get(CONF_NAME)
    serial_no = entry.data.get(SERIAL_NO)
    ip_address = entry.data.get(CONF_IP_ADDRESS)
    port_no = entry.data.get(CONF_PORT)
    password = entry.data.get(CONF_PASSWORD)

    data_handler = AlsavoPro(name, serial_no, ip_address, port_no, password)
    data_handler.entity_identity = entry.data.get("entity_identity", f"{name}_{serial_no}")
    data_handler.device_identity = entry.data.get("device_identity", serial_no)
    try:
        await data_handler.update()
        data_coordinator = AlsavoProDataCoordinator(hass, data_handler)
        hass.data.setdefault(DOMAIN, {})[entry.entry_id] = data_coordinator
        await hass.config_entries.async_forward_entry_setups(
            entry, ["binary_sensor", "sensor", "climate", "number"]
        )

        async def async_stop(_event):
            await data_handler.async_close()

        entry.async_on_unload(
            hass.bus.async_listen_once(EVENT_HOMEASSISTANT_STOP, async_stop)
        )
        return True
    except BaseException:
        await data_handler.async_close()
        hass.data.get(DOMAIN, {}).pop(entry.entry_id, None)
        raise


async def async_unload_entry(hass, config_entry):
    """Unload a config entry."""
    unload_ok = await hass.config_entries.async_unload_platforms(
        config_entry, ["binary_sensor", "climate", "sensor", "number"]
    )
    if unload_ok:
        coordinator = hass.data[DOMAIN].pop(config_entry.entry_id, None)
        if coordinator is not None:
            await coordinator.data_handler.async_close()
    return unload_ok



class AlsavoProDataCoordinator(DataUpdateCoordinator):
    def __init__(self, hass, data_handler):
        """Initialize my coordinator."""
        super().__init__(
            hass,
            _LOGGER,
            # Name of the data. For logging purposes.
            name="AlsavoPro",
            # Polling interval. Will only be polled if there are subscribers.
            update_interval=timedelta(seconds=15),
        )
        self.data_handler = data_handler

    async def _async_update_data(self):
        await self.data_handler.update()
        if not self.data_handler.is_online:
            raise UpdateFailed(
                self.data_handler.last_update_error or "Heat pump unavailable"
            )
        return self.data_handler


class AlsavoProEntity:
    """Mixin providing device information and consistent availability."""

    @property
    def available(self) -> bool:
        """Do not report sensor values when the cached data is too old."""
        return self._data_handler.is_online

    @property
    def device_info(self) -> DeviceInfo:
        """Return device information."""
        return DeviceInfo(
            identifiers={(DOMAIN, self._data_handler.device_identity)},
            name=self._data_handler.name,
            manufacturer="Alsavo/Zealux",
            model="Swim&Fun 1401/1402",
            serial_number=str(self._data_handler.serial_no),
            hw_version=str(self._data_handler.get_status_value(65)),
            sw_version=str(self._data_handler.get_status_value(66)),
        )
