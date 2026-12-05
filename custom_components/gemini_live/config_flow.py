"""Config flow for Gemini Live WebSocket integration."""

from __future__ import annotations

import logging
from typing import Any
import voluptuous as vol

from homeassistant import config_entries
from homeassistant.core import callback
from homeassistant.helpers import selector

from .const import (
    CONF_DETAILED_LOGGING,
    CONF_NATIVE_RATE_OUTPUT,
    CONF_SERVER_URL,
    CONF_SUPPORT_BARGE_IN,
    DEFAULT_DETAILED_LOGGING,
    DEFAULT_NATIVE_RATE_OUTPUT,
    DEFAULT_SERVER_URL,
    DEFAULT_SUPPORT_BARGE_IN,
    DOMAIN,
)

_LOGGER = logging.getLogger(__name__)

STEP_USER_DATA_SCHEMA = vol.Schema(
    {
        vol.Required(CONF_SERVER_URL, default=DEFAULT_SERVER_URL): selector.TextSelector(
            selector.TextSelectorConfig(type=selector.TextSelectorType.URL)
        ),
    }
)


class GeminiLiveConfigFlow(config_entries.ConfigFlow, domain=DOMAIN):
    """Handle a config flow for Gemini Live WebSocket."""

    VERSION = 1

    async def async_step_user(
        self, user_input: dict[str, Any] | None = None
    ) -> config_entries.ConfigFlowResult:
        """Handle the initial step."""
        errors: dict[str, str] = {}
        if user_input is not None:
            server_url = user_input.get(CONF_SERVER_URL, DEFAULT_SERVER_URL)
            return self.async_create_entry(
                title=f"Gemini Live ({server_url})",
                data=user_input,
            )

        return self.async_show_form(
            step_id="user",
            data_schema=STEP_USER_DATA_SCHEMA,
            errors=errors,
        )

    @staticmethod
    @callback
    def async_get_options_flow(
        config_entry: config_entries.ConfigEntry,
    ) -> config_entries.OptionsFlow:
        """Create the options flow."""
        return GeminiLiveOptionsFlow(config_entry)


class GeminiLiveOptionsFlow(config_entries.OptionsFlow):
    """Options flow for Gemini Live."""

    def __init__(self, config_entry: config_entries.ConfigEntry) -> None:
        """Initialize options flow."""
        self.config_entry = config_entry

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> config_entries.ConfigFlowResult:
        """Manage the options."""
        if user_input is not None:
            return self.async_create_entry(title="", data=user_input)

        config = {**self.config_entry.data, **self.config_entry.options}
        schema = vol.Schema(
            {
                vol.Required(
                    CONF_SERVER_URL,
                    default=config.get(CONF_SERVER_URL, DEFAULT_SERVER_URL),
                ): selector.TextSelector(
                    selector.TextSelectorConfig(type=selector.TextSelectorType.URL)
                ),
                vol.Optional(
                    CONF_NATIVE_RATE_OUTPUT,
                    default=config.get(
                        CONF_NATIVE_RATE_OUTPUT, DEFAULT_NATIVE_RATE_OUTPUT
                    ),
                ): selector.BooleanSelector(),
                vol.Optional(
                    CONF_SUPPORT_BARGE_IN,
                    default=config.get(
                        CONF_SUPPORT_BARGE_IN, DEFAULT_SUPPORT_BARGE_IN
                    ),
                ): selector.BooleanSelector(),
                vol.Optional(
                    CONF_DETAILED_LOGGING,
                    default=config.get(
                        CONF_DETAILED_LOGGING, DEFAULT_DETAILED_LOGGING
                    ),
                ): selector.BooleanSelector(),
            }
        )

        return self.async_show_form(step_id="init", data_schema=schema)
