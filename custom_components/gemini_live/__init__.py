"""Gemini Live voice-model integration via WebSocket."""

import logging

from typing import Any

try:
    from homeassistant.config_entries import ConfigEntry
    from homeassistant.core import HomeAssistant
    from . import conversation, stt, tts  # noqa: F401
except ImportError:
    ConfigEntry = Any  # type: ignore[assignment, misc]
    HomeAssistant = Any  # type: ignore[assignment, misc]
from .const import (
    CONF_DETAILED_LOGGING,
    DEFAULT_DETAILED_LOGGING,
    DOMAIN,
    GEMINI_TURN_STORE_KEY,
)
from .runtime import TurnStore
from .utils import set_detailed_logging

_LOGGER = logging.getLogger(__name__)


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Set up the Gemini Live WebSocket component from a config entry."""
    config = {**entry.data, **entry.options}
    hass.data.setdefault(DOMAIN, {})
    set_detailed_logging(bool(config.get(CONF_DETAILED_LOGGING, DEFAULT_DETAILED_LOGGING)))

    hass.data[DOMAIN][entry.entry_id] = {
        **entry.data,
        **entry.options,
        GEMINI_TURN_STORE_KEY: TurnStore(),
    }

    entry.async_on_unload(entry.add_update_listener(update_listener))

    await hass.config_entries.async_forward_entry_setups(
        entry, ["stt", "tts", "conversation"]
    )
    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Unload a config entry."""
    unload_ok = await hass.config_entries.async_unload_platforms(
        entry, ["stt", "tts", "conversation"]
    )
    if unload_ok:
        hass.data[DOMAIN].pop(entry.entry_id, None)
    return unload_ok


async def update_listener(hass: HomeAssistant, entry: ConfigEntry) -> None:
    """Handle options update by reloading the entry."""
    _LOGGER.debug("Gemini Live entry updated, reloading")
    await hass.config_entries.async_reload(entry.entry_id)
