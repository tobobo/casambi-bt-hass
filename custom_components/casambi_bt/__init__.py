"""The Casambi Bluetooth integration."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterable
from datetime import timedelta
import logging
from pathlib import Path
from typing import Any, Final

from bleak.exc import BleakCharacteristicNotFoundError
from bleak_retry_connector import close_stale_connections_by_address

from CasambiBt import Casambi, Group, Scene, Unit, UnitControlType
from CasambiBt.errors import AuthenticationError, BluetoothError, NetworkNotFoundError

from homeassistant.components import bluetooth
from homeassistant.config_entries import ConfigEntry, ConfigEntryState
from homeassistant.const import CONF_ADDRESS, CONF_PASSWORD
from homeassistant.core import CALLBACK_TYPE, HomeAssistant, callback
from homeassistant.exceptions import (
    ConfigEntryAuthFailed,
    ConfigEntryError,
    ConfigEntryNotReady,
)
from homeassistant.helpers.event import async_call_later
from homeassistant.helpers.httpx_client import get_async_client

from . import cache_lock_fix
from .const import DOMAIN, PLATFORMS

try:
    from dbus_fast import BusType, Message, MessageType
    from dbus_fast.aio import MessageBus

    _HAS_DBUS = True
except ImportError:
    _HAS_DBUS = False

_LOGGER: Final = logging.getLogger(__name__)

_BLUEZ: Final = "org.bluez"

# ConfigEntryError is terminal: HA never retries it on its own. Unrecognised
# setup errors still surface as errors, but reload on this cadence so a one-off
# failure can't leave the lights unavailable until someone notices.
_SETUP_ERROR_RETRY: Final = timedelta(minutes=5)

# Kept outside the entry: HA runs an entry's on_unload callbacks as soon as its
# setup fails, which would cancel the retry before it fires.
_setup_error_retries: dict[str, CALLBACK_TYPE] = {}


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Set up Casambi Bluetooth from a config entry."""
    # Must run before any cache access; a leaked global lock in CasambiBt is
    # otherwise unrecoverable short of an HA restart. describe() reads the
    # library source off disk, so keep it off the event loop.
    cache_lock_fix.apply(
        await hass.async_add_executor_job(cache_lock_fix.describe)
    )

    _cancel_setup_error_retry(entry.entry_id)

    api = CasambiApi(hass, entry, entry.data[CONF_ADDRESS], entry.data[CONF_PASSWORD])
    try:
        await api.connect()
    except ConfigEntryError:
        _schedule_setup_error_retry(hass, entry)
        raise
    hass.data.setdefault(DOMAIN, {})[entry.entry_id] = api

    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)

    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Unload a config entry."""
    unload_ok = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)

    casa_api: CasambiApi = hass.data[DOMAIN][entry.entry_id]
    await casa_api.disconnect()

    if unload_ok:
        hass.data[DOMAIN].pop(entry.entry_id)

    return unload_ok


async def async_remove_entry(hass: HomeAssistant, entry: ConfigEntry) -> None:
    """Drop any pending setup retry for a removed entry."""
    _cancel_setup_error_retry(entry.entry_id)


@callback
def _schedule_setup_error_retry(hass: HomeAssistant, entry: ConfigEntry) -> None:
    entry_id = entry.entry_id

    @callback
    def _retry(_now: Any) -> None:
        _setup_error_retries.pop(entry_id, None)
        current = hass.config_entries.async_get_entry(entry_id)
        if (
            hass.is_stopping
            or current is None
            or current.state is not ConfigEntryState.SETUP_ERROR
        ):
            return
        _LOGGER.info("Retrying setup of %s after an unexpected error.", entry.title)
        hass.config_entries.async_schedule_reload(entry_id)

    _cancel_setup_error_retry(entry_id)
    _setup_error_retries[entry_id] = async_call_later(
        hass, _SETUP_ERROR_RETRY, _retry
    )
    _LOGGER.warning(
        "Setup of %s failed unexpectedly; retrying in %s.",
        entry.title,
        _SETUP_ERROR_RETRY,
    )


def _cancel_setup_error_retry(entry_id: str) -> None:
    if cancel := _setup_error_retries.pop(entry_id, None):
        cancel()


def get_cache_dir(hass: HomeAssistant) -> Path:
    """Return the cache dir that should be used by CasambiBt."""
    conf_path = Path(hass.config.config_dir)
    return conf_path / ".storage" / DOMAIN


async def _bluez_get_objects(bus: MessageBus) -> dict[str, Any]:
    reply = await bus.call(
        Message(
            destination=_BLUEZ,
            path="/",
            interface="org.freedesktop.DBus.ObjectManager",
            member="GetManagedObjects",
        )
    )
    if reply.message_type != MessageType.METHOD_RETURN:
        raise RuntimeError(f"GetManagedObjects failed: {reply.body}")
    return reply.body[0]


def _bluez_device_paths(objects: dict[str, Any], address: str) -> list[str]:
    suffix = "dev_" + address.replace(":", "_").upper()
    return [
        path
        for path, ifaces in objects.items()
        if path.endswith(suffix) and "org.bluez.Device1" in ifaces
    ]


def _bluez_state_poisoned(objects: dict[str, Any], address: str) -> bool:
    """Check for a stale notify session on a disconnected device.

    Signature of the post-power-cycle failure: BlueZ has Notifying=true on a
    GATT characteristic although the device is disconnected. StartNotify will
    then skip the CCCD write on the next connect and the unit never initiates
    the key exchange.
    """
    for dev_path in _bluez_device_paths(objects, address):
        dev = objects[dev_path]["org.bluez.Device1"]
        if "Connected" in dev and dev["Connected"].value:
            continue
        for path, ifaces in objects.items():
            if not path.startswith(dev_path + "/"):
                continue
            char = ifaces.get("org.bluez.GattCharacteristic1")
            if char and "Notifying" in char and char["Notifying"].value:
                return True
    return False


class CasambiApi:
    """Defines a Casambi API."""

    def __init__(
        self,
        hass: HomeAssistant,
        conf_entry: ConfigEntry,
        address: str,
        password: str,
    ) -> None:
        """Initialize a Casambi API."""

        self.hass = hass
        self.conf_entry = conf_entry
        self.address = address
        self.password = password
        self.casa: Casambi = Casambi(get_async_client(hass), get_cache_dir(hass))

        self._callback_map: dict[int, list[Callable[[Unit], None]]] = {}
        self._cancel_bluetooth_callback: Callable[[], None] | None = None
        self._reconnect_lock = asyncio.Lock()
        self._first_disconnect = True

    def _register_bluetooth_callback(self) -> None:
        self._cancel_bluetooth_callback = bluetooth.async_register_callback(
            self.hass,
            self._bluetooth_callback,
            {"address": self.address, "connectable": True},
            bluetooth.BluetoothScanningMode.ACTIVE,
        )

    async def _reset_bluetooth_state(self, only_if_poisoned: bool = False) -> bool:
        """Purge BlueZ's device object for our address and await rediscovery.

        When a Casambi unit is power cycled the BLE link dies uncleanly and
        BlueZ can be left holding a notify session (Notifying=true) for the
        auth characteristic. Because all of HA shares one D-Bus connection,
        the session survives config-entry reloads; the next StartNotify skips
        the CCCD write, the rebooted unit (whose CCCD was wiped) never starts
        the key exchange, and every reconnect times out. A full HA restart
        "fixes" this only because BlueZ drops sessions when HA's D-Bus
        connection dies. Removing the device object purges the stale session
        without a restart.
        """
        if not _HAS_DBUS:
            return False
        bus = None
        try:
            async with asyncio.timeout(30):
                bus = await MessageBus(bus_type=BusType.SYSTEM).connect()
                objects = await _bluez_get_objects(bus)
                if only_if_poisoned and not _bluez_state_poisoned(
                    objects, self.address
                ):
                    return False
                paths = _bluez_device_paths(objects, self.address)
                if not paths:
                    return False
                for path in paths:
                    adapter = objects[path]["org.bluez.Device1"]["Adapter"].value
                    _LOGGER.info(
                        "Removing BlueZ device %s to clear stale GATT/notify state",
                        path,
                    )
                    reply = await bus.call(
                        Message(
                            destination=_BLUEZ,
                            path=adapter,
                            interface="org.bluez.Adapter1",
                            member="RemoveDevice",
                            signature="o",
                            body=[path],
                        )
                    )
                    if reply.message_type != MessageType.METHOD_RETURN:
                        _LOGGER.warning(
                            "RemoveDevice failed for %s: %s", path, reply.body
                        )
                # The unit advertises about once a second; wait until the
                # adapter has rediscovered it so connect() has a BlueZ device
                # object to talk to again.
                while True:
                    await asyncio.sleep(1)
                    objects = await _bluez_get_objects(bus)
                    if _bluez_device_paths(objects, self.address):
                        _LOGGER.debug("BlueZ device reappeared after reset.")
                        return True
        except TimeoutError:
            _LOGGER.warning(
                "BlueZ device did not reappear after removal; "
                "next connect attempt may fail and will be retried"
            )
            return True
        except Exception:  # noqa: BLE001
            _LOGGER.warning("BlueZ state reset failed.", exc_info=True)
            return False
        finally:
            if bus is not None:
                bus.disconnect()

    async def connect(self) -> None:
        """Connect to the Casmabi network."""
        try:
            device = bluetooth.async_ble_device_from_address(
                self.hass, self.address, connectable=True
            )
            if not device:
                raise NetworkNotFoundError  # noqa: TRY301

            # Self-heal the post-power-cycle poisoned BlueZ state (see
            # _reset_bluetooth_state). No-op when the state is healthy, so
            # this is cheap on normal startups and manual reloads.
            if await self._reset_bluetooth_state(only_if_poisoned=True):
                _LOGGER.info("Cleared poisoned BlueZ state before connecting.")

            # A config-entry reload/retry (unlike a full HA restart) does NOT reset
            # HA's Bluetooth stack, so a dead-but-"connected" BlueZ link to this
            # device can survive. When that happens the connect "succeeds" but
            # start_notify never delivers, hanging exchangeKey(). Proactively drop
            # any lingering connection to this address across all adapters first.
            try:
                async with asyncio.timeout(10):
                    await close_stale_connections_by_address(self.address)
            except Exception:  # noqa: BLE001
                _LOGGER.debug("Stale-connection cleanup failed.", exc_info=True)

            self.casa.registerDisconnectCallback(self._casa_disconnect)
            self.casa.registerUnitChangedHandler(self._unit_changed_handler)

            async with asyncio.timeout(30):
                await self.casa.connect(device, self.password)
            self._first_disconnect = True
        except TimeoutError as err:
            raise ConfigEntryNotReady("Timed out connecting to Casambi") from err
        except BluetoothError as err:
            raise ConfigEntryNotReady("Failed to use bluetooth") from err
        except BleakCharacteristicNotFoundError as err:
            # BlueZ occasionally resolves an incomplete service list (seen
            # missing the auth characteristic); a fresh connect gets it right.
            raise ConfigEntryNotReady(
                f"Incomplete GATT services from {self.address}: {err}"
            ) from err
        except NetworkNotFoundError as err:
            raise ConfigEntryNotReady(
                f"Network with address {self.address} wasn't found"
            ) from err
        except AuthenticationError as err:
            raise ConfigEntryAuthFailed(
                f"Failed to authenticate to network {self.address}"
            ) from err
        except Exception as err:  # pylint: disable=broad-except
            raise ConfigEntryError(
                f"Unexpected error creating network {self.address}"
            ) from err

        # Only register bluetooth callback after connection.
        # Otherwise we get an immediate callback and attempt two connections at once.
        if not self._cancel_bluetooth_callback:
            self._register_bluetooth_callback()

    @property
    def available(self) -> bool:
        """Return True if the controller is available."""
        return self.casa.connected

    def get_units(
        self, control_types: list[UnitControlType] | None = None
    ) -> Iterable[Unit]:
        """Return all units in the network optionally filtered by control type."""

        if not control_types:
            return self.casa.units

        return filter(
            lambda u: any(uc.type in control_types for uc in u.unitType.controls),  # type: ignore[arg-type]
            self.casa.units,
        )

    def get_groups(self) -> Iterable[Group]:
        """Return all groups in the network."""

        return self.casa.groups

    def get_scenes(self) -> Iterable[Scene]:
        """Return all scenes in the network."""

        return self.casa.scenes

    async def disconnect(self) -> None:
        """Disconnects from the controller and disables automatic reconnect."""
        async with self._reconnect_lock:
            if self._cancel_bluetooth_callback is not None:
                self._cancel_bluetooth_callback()
                self._cancel_bluetooth_callback = None

            # This needs to happen before we disconnect.
            # We don't want to be informed about disconnects initiated by us.
            self.casa.unregisterDisconnectCallback(self._casa_disconnect)

            try:
                async with asyncio.timeout(15):
                    await self.casa.disconnect()
            except Exception:
                _LOGGER.exception("Error during disconnect.")
            self.casa.unregisterUnitChangedHandler(self._unit_changed_handler)

    @callback
    def _casa_disconnect(self) -> None:
        if self._first_disconnect:
            self._first_disconnect = False
            self.conf_entry.async_create_background_task(
                self.hass, self._delayed_reconnect(), "Delayed reconnect"
            )

    async def _delayed_reconnect(self) -> None:
        # Keep retrying until we are connected again. The advertisement
        # callback is not a reliable retrigger: Casambi advertisement data is
        # static, so after a failed reconnect HA may never fire it again and
        # the integration used to stay dead until the next HA restart.
        delay = 30
        while True:
            await asyncio.sleep(delay)
            delay = 60

            async with self._reconnect_lock:
                if self.casa.connected:
                    return

            device = bluetooth.async_ble_device_from_address(self.hass, self.address)
            if device is None:
                _LOGGER.debug("Delaying reconnect. HA reports device not present.")
                continue

            _LOGGER.debug("Starting delayed reconnect.")
            try:
                await self.try_reconnect()
                if self.casa.connected:
                    return
            except Exception:
                _LOGGER.exception("Error during reconnect. This is not unusual.")

    async def try_reconnect(self) -> None:
        """Attempts to reconnect to the Casambi network with a fresh object."""
        if self._reconnect_lock.locked():
            return
        await self._reconnect_lock.acquire()
        try:
            # Best-effort cleanup of the old (poisoned) object. Discarded either
            # way, so never let it block.
            try:
                async with asyncio.timeout(15):
                    await self.casa.disconnect()
            except Exception:  # noqa: BLE001
                _LOGGER.debug(
                    "Ignoring failure disconnecting stale object.", exc_info=True
                )

            # Purge the BlueZ device object. After a power cycle BlueZ holds a
            # stale notify session that silently breaks the key exchange on
            # every reconnect; removal is cheap (the unit is rediscovered
            # within seconds) so always start from a clean slate here.
            await self._reset_bluetooth_state()

            # Fresh object => clean library state, like a config-entry reload.
            self.casa = Casambi(get_async_client(self.hass), get_cache_dir(self.hass))
            await self.connect()
        finally:
            self._reconnect_lock.release()

    def register_unit_updates(self, unit: Unit, c: Callable[[Unit], None]) -> None:
        """Register a callback for unit updates.

        :param unit: The unit for which changes should be reported.
        :param c: The callback.
        """
        self._callback_map.setdefault(unit.deviceId, []).append(c)

    def unregister_unit_updates(self, unit: Unit, c: Callable[[Unit], None]) -> None:
        """Unregister a callback for unit updates.

        :param unit: The unit for which changes should no longer be reported.
        :param c: The callback.
        """
        self._callback_map[unit.deviceId].remove(c)

    @callback
    def _unit_changed_handler(self, unit: Unit) -> None:
        if unit.deviceId not in self._callback_map:
            return
        for c in self._callback_map[unit.deviceId]:
            c(unit)

    @callback
    def _bluetooth_callback(
        self,
        service_info: bluetooth.BluetoothServiceInfoBleak,
        _change: bluetooth.BluetoothChange,
    ) -> None:
        if not self.casa.connected and service_info.connectable:
            self.conf_entry.async_create_background_task(
                self.hass, self.try_reconnect(), "Reconnect"
            )
