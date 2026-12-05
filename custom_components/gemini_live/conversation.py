"""Conversation platform for Gemini Live over WebSocket and HTTP."""

from __future__ import annotations

import logging
from typing import Any

import aiohttp
from homeassistant.components import conversation
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.entity_platform import AddEntitiesCallback
from homeassistant.helpers.intent import IntentResponse

from .const import (
    CONF_SERVER_URL,
    DEFAULT_SERVER_URL,
    DOMAIN,
    GEMINI_LIVE_TTS_PLACEHOLDER,
    GEMINI_TURN_STORE_KEY,
    SUPPORTED_LANGUAGES,
    get_http_assist_url,
)
from .runtime import TurnStore, new_conversation_id

_LOGGER = logging.getLogger(__name__)


async def async_setup_entry(
    hass: HomeAssistant,
    config_entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up Gemini Live conversation agent."""
    async_add_entities([GeminiLiveConversationAgent(hass, config_entry)])


class GeminiLiveConversationAgent(conversation.ConversationEntity):
    """Conversation agent delegating to the backend agent."""

    _attr_supported_features = conversation.ConversationEntityFeature.CONTROL
    _attr_supports_streaming = False
    integration_domain = DOMAIN
    integration_name = "Gemini Live"
    tts_placeholder = GEMINI_LIVE_TTS_PLACEHOLDER
    supported_language_codes = SUPPORTED_LANGUAGES

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry) -> None:
        """Initialize the agent."""
        self.hass = hass
        self.entry = entry
        self._name = self.integration_name
        self._unique_id = f"{entry.entry_id}_conversation"

    @property
    def name(self) -> str:
        """Return the name of the entity."""
        return self._name

    @property
    def unique_id(self) -> str:
        """Return a unique ID."""
        return self._unique_id

    @property
    def supported_languages(self) -> list[str] | str:
        """Return supported languages."""
        return self.supported_language_codes

    async def async_process(
        self, user_input: conversation.ConversationInput
    ) -> conversation.ConversationResult:
        """Process a conversation input (voice pass-through or typed text)."""
        entry_data = self.hass.data[self.integration_domain][self.entry.entry_id]
        turn_store: TurnStore = entry_data[GEMINI_TURN_STORE_KEY]
        language = user_input.language or "en"
        input_text = user_input.text or ""
        conversation_id = user_input.conversation_id or new_conversation_id()

        _LOGGER.debug(
            "Conversation agent received text: %r (conversation_id=%s)",
            input_text[:80],
            conversation_id,
        )

        # Check for pre-processed voice turn from the STT stage
        voice_turn = turn_store.take_voice_turn(conversation_id, input_text)
        if voice_turn:
            tts_message = voice_turn.assistant_text
            turn_store.add_audio(tts_message, voice_turn.audio)
            response = IntentResponse(language=language)
            response.async_set_speech(tts_message)
            return conversation.ConversationResult(
                response=response,
                conversation_id=conversation_id,
            )

        # Text input fallback: call backend HTTP /assist endpoint
        config = {**self.entry.data, **self.entry.options}
        server_url = config.get(CONF_SERVER_URL, DEFAULT_SERVER_URL)
        http_assist_url = get_http_assist_url(server_url)

        session = async_get_clientsession(self.hass)
        assistant_text = ""
        try:
            payload = {
                "text": input_text,
                "conversation_id": conversation_id,
                "language": language,
            }
            async with session.post(
                http_assist_url,
                json=payload,
                timeout=aiohttp.ClientTimeout(total=30),
            ) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    assistant_text = data.get("message", "")
                else:
                    _LOGGER.error(
                        "Backend /assist returned HTTP %s: %s",
                        resp.status,
                        await resp.text(),
                    )
                    assistant_text = "Sorry, I received an error from the assistant."
        except Exception as exc:  # noqa: BLE001
            _LOGGER.exception("Error calling backend /assist: %s", exc)
            assistant_text = "Sorry, I could not connect to the assistant service."

        response = IntentResponse(language=language)
        response.async_set_speech(assistant_text)
        return conversation.ConversationResult(
            response=response,
            conversation_id=conversation_id,
        )
