"""Speech-to-text platform for Gemini Live over WebSocket."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterable
from contextlib import suppress
import json
import logging
import time
from typing import Any
from uuid import uuid4

import aiohttp
from homeassistant.components import stt
from homeassistant.components.stt import (
    AudioBitRates,
    AudioChannels,
    AudioCodecs,
    AudioFormats,
    AudioSampleRates,
    SpeechMetadata,
    SpeechResult,
    SpeechResultState,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.helpers import chat_session
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.entity_platform import AddEntitiesCallback

from .compat import supports_tts_interruption
from .const import (
    CONF_NATIVE_RATE_OUTPUT,
    CONF_RESPONSE_TIMEOUT,
    CONF_SERVER_URL,
    CONF_SUPPORT_BARGE_IN,
    DEFAULT_NATIVE_RATE_OUTPUT,
    DEFAULT_RESPONSE_TIMEOUT,
    DEFAULT_SERVER_URL,
    DEFAULT_SUPPORT_BARGE_IN,
    DOMAIN,
    GEMINI_LIVE_TTS_PLACEHOLDER,
    GEMINI_TURN_STORE_KEY,
    SUPPORTED_LANGUAGES,
    get_ws_assist_url,
)
from .runtime import (
    AudioStream,
    PipelineTurn,
    TextStream,
    TurnStore,
    active_pipeline_context,
)
from .utils import PCM24kTo16kStreamResampler

_LOGGER = logging.getLogger(__name__)

OPTIMAL_STREAM_CHUNK_SIZE = 1280  # 40ms of 16kHz 16-bit mono PCM


async def async_setup_entry(
    hass: HomeAssistant,
    config_entry: ConfigEntry,
    async_add_entities: AddEntitiesCallback,
) -> None:
    """Set up Gemini Live STT platform."""
    async_add_entities([GeminiLiveSTT(hass, config_entry)])


class GeminiLiveSTT(stt.SpeechToTextEntity):
    """Speech-to-text entity streaming directly to the Gemini Live WebSocket server."""

    _attr_should_poll = False
    integration_domain = DOMAIN
    integration_name = "Gemini Live"
    tts_placeholder = GEMINI_LIVE_TTS_PLACEHOLDER
    supported_language_codes = SUPPORTED_LANGUAGES

    def __init__(self, hass: HomeAssistant, entry: ConfigEntry) -> None:
        """Initialize the STT entity."""
        self.hass = hass
        self.entry = entry
        self._attr_name = self.integration_name
        self._attr_unique_id = f"{entry.entry_id}_stt"

    @property
    def supported_languages(self) -> list[str]:
        """Return supported languages."""
        return self.supported_language_codes

    @property
    def supported_formats(self) -> list[AudioFormats]:
        """Return supported audio formats."""
        return [AudioFormats.WAV, AudioFormats.OGG]

    @property
    def supported_codecs(self) -> list[AudioCodecs]:
        """Return supported audio codecs."""
        return [AudioCodecs.PCM]

    @property
    def supported_bit_rates(self) -> list[AudioBitRates]:
        """Return supported bit rates."""
        return [AudioBitRates.BITRATE_16]

    @property
    def supported_sample_rates(self) -> list[AudioSampleRates]:
        """Return supported sample rates."""
        return [AudioSampleRates.SAMPLERATE_16000]

    @property
    def supported_channels(self) -> list[AudioChannels]:
        """Return supported audio channels."""
        return [AudioChannels.CHANNEL_MONO]

    async def async_process_audio_stream(
        self,
        metadata: SpeechMetadata,
        stream: AsyncIterable[bytes],
    ) -> SpeechResult:
        """Forward microphone audio to WebSocket and handle the response turn."""
        turn_id = uuid4().hex[:8]
        config = {**self.entry.data, **self.entry.options}
        server_url = config.get(CONF_SERVER_URL, DEFAULT_SERVER_URL)
        native_rate_output = bool(
            config.get(CONF_NATIVE_RATE_OUTPUT, DEFAULT_NATIVE_RATE_OUTPUT)
        )
        response_timeout = float(
            config.get(CONF_RESPONSE_TIMEOUT, DEFAULT_RESPONSE_TIMEOUT)
        )

        current_chat_session = chat_session.current_session.get()
        if current_chat_session is not None:
            conversation_id = current_chat_session.conversation_id
        else:
            conversation_id, _device_id, _context = active_pipeline_context(
                self.hass, self.entity_id
            )

        ws_url = get_ws_assist_url(server_url, conversation_id=conversation_id)
        _LOGGER.debug(
            "[turn=%s] Connecting to WebSocket: %s (conversation_id=%s)",
            turn_id,
            ws_url,
            conversation_id,
        )

        entry_data = self.hass.data[self.integration_domain][self.entry.entry_id]
        turn_store: TurnStore = entry_data[GEMINI_TURN_STORE_KEY]

        response_audio_stream = AudioStream()
        response_audio_resampler = PCM24kTo16kStreamResampler()
        response_text_stream = TextStream()
        first_audio = asyncio.Event()
        input_transcript_parts: list[str] = []
        fallback_user_text = f"{self.tts_placeholder} {turn_id}"

        last_audio_activity = time.monotonic()
        audio_received = False
        client_session = async_get_clientsession(self.hass)
        session_ready = asyncio.Event()
        session_error: list[Exception] = []

        async def run_websocket_turn() -> None:
            """Manage the full-duplex WebSocket session independently of the STT return."""
            nonlocal last_audio_activity, audio_received
            try:
                async with client_session.ws_connect(
                    ws_url, heartbeat=15.0, autoclose=True
                ) as ws:
                    _LOGGER.debug("[turn=%s] WebSocket connected to backend", turn_id)
                    session_ready.set()

                    async def send_audio() -> None:
                        try:
                            audio_buffer = bytearray()
                            first_chunk = True
                            async for chunk in stream:
                                if not chunk:
                                    continue
                                if first_chunk:
                                    first_chunk = False
                                    if chunk[:4] == b"RIFF":
                                        data_offset = chunk.find(b"data")
                                        if data_offset != -1:
                                            chunk = chunk[data_offset + 8 :]

                                audio_buffer.extend(chunk)
                                while len(audio_buffer) >= OPTIMAL_STREAM_CHUNK_SIZE:
                                    send_chunk = bytes(
                                        audio_buffer[:OPTIMAL_STREAM_CHUNK_SIZE]
                                    )
                                    del audio_buffer[:OPTIMAL_STREAM_CHUNK_SIZE]
                                    await ws.send_bytes(send_chunk)

                            if audio_buffer:
                                await ws.send_bytes(bytes(audio_buffer))

                            _LOGGER.debug(
                                "[turn=%s] Microphone stream ended. Streaming silence for VAD...",
                                turn_id,
                            )
                            # Keep streaming silence until Gemini starts responding
                            # so Gemini's Voice Activity Detection detects the end of speech.
                            silence_frame = b"\x00" * OPTIMAL_STREAM_CHUNK_SIZE
                            silence_deadline = time.monotonic() + 5.0
                            while (
                                not first_audio.is_set()
                                and time.monotonic() < silence_deadline
                                and not ws.closed
                            ):
                                await ws.send_bytes(silence_frame)
                                await asyncio.sleep(0.04)

                            _LOGGER.debug("[turn=%s] Audio sender completed", turn_id)
                        except (asyncio.CancelledError, aiohttp.ClientError):
                            raise
                        except Exception as exc:  # noqa: BLE001
                            _LOGGER.warning("[turn=%s] Error in send_audio: %s", turn_id, exc)
                            raise

                    async def receive_responses() -> None:
                        nonlocal last_audio_activity, audio_received
                        try:
                            async for msg in ws:
                                if msg.type == aiohttp.WSMsgType.BINARY:
                                    if not msg.data:
                                        continue
                                    audio_received = True
                                    last_audio_activity = time.monotonic()
                                    if not first_audio.is_set():
                                        first_audio.set()

                                    pcm_chunk = (
                                        msg.data
                                        if native_rate_output
                                        else response_audio_resampler.process(msg.data)
                                    )
                                    await response_audio_stream.add_chunk(pcm_chunk)

                                elif msg.type == aiohttp.WSMsgType.TEXT:
                                    try:
                                        data = json.loads(msg.data)
                                        if data.get("type") == "transcript":
                                            speaker = data.get("speaker")
                                            text_val = (
                                                data.get("text")
                                                or data.get("transcript")
                                                or ""
                                            )
                                            if speaker == "user":
                                                input_transcript_parts.append(text_val)
                                            elif speaker == "assistant":
                                                response_text_stream.add_chunk(text_val)
                                    except Exception:  # noqa: BLE001
                                        pass

                                elif msg.type in (
                                    aiohttp.WSMsgType.CLOSED,
                                    aiohttp.WSMsgType.CLOSING,
                                    aiohttp.WSMsgType.ERROR,
                                ):
                                    _LOGGER.debug(
                                        "[turn=%s] WebSocket closed by server: %s",
                                        turn_id,
                                        msg.type,
                                    )
                                    break
                        finally:
                            if not native_rate_output:
                                await response_audio_stream.add_chunk(
                                    response_audio_resampler.flush()
                                )

                    send_task = asyncio.create_task(send_audio())
                    receive_task = asyncio.create_task(receive_responses())

                    try:
                        # Monitor receive_task and detect assistant completion via audio inactivity
                        while not receive_task.done():
                            if audio_received and (
                                time.monotonic() - last_audio_activity > 10.0
                            ):
                                _LOGGER.debug(
                                    "[turn=%s] Model speech ended (audio inactivity); closing turn",
                                    turn_id,
                                )
                                break
                            await asyncio.sleep(0.05)
                    finally:
                        send_task.cancel()
                        with suppress(asyncio.CancelledError):
                            await send_task
                        if not receive_task.done():
                            receive_task.cancel()
                            with suppress(asyncio.CancelledError):
                                await receive_task

            except Exception as exc:  # noqa: BLE001
                _LOGGER.exception("[turn=%s] Error in WebSocket session: %s", turn_id, exc)
                session_error.append(exc)
            finally:
                response_audio_stream.finish()
                response_text_stream.finish()
                session_ready.set()

        # Start the full-duplex session as a background task
        session_task = getattr(self.hass, "async_create_background_task", None)
        if session_task is not None:
            turn_task = self.hass.async_create_background_task(
                run_websocket_turn(), f"gemini_live_turn_{turn_id}"
            )
        else:
            turn_task = asyncio.create_task(run_websocket_turn())

        try:
            # Wait for connection to be established
            await session_ready.wait()
            if session_error:
                raise session_error[0]

            # Wait for Gemini Live to respond with the first audio chunk
            try:
                await asyncio.wait_for(first_audio.wait(), timeout=response_timeout)
            except TimeoutError:
                _LOGGER.warning(
                    "[turn=%s] Timeout waiting for model audio response",
                    turn_id,
                )
                turn_task.cancel()
                return SpeechResult("", SpeechResultState.ERROR)

            # Zero-latency transcript handoff:
            # If transcript arrived with or before first audio, send it.
            # Otherwise use fallback token immediately so audio is not delayed.
            user_text = (
                "".join(input_transcript_parts).strip() or fallback_user_text
            )
            tts_message = f"{self.tts_placeholder} {turn_id}"

            turn_store.add_voice_turn(
                PipelineTurn(
                    conversation_id=conversation_id,
                    user_text=user_text,
                    assistant_text=tts_message,
                    audio=response_audio_stream,
                    assistant_text_stream=response_text_stream,
                )
            )

            _LOGGER.debug(
                "[turn=%s] STT stage released to Conversation & TTS; user_transcript=%r",
                turn_id,
                user_text[:80],
            )
            return SpeechResult(user_text, SpeechResultState.SUCCESS)

        except asyncio.CancelledError:
            _LOGGER.debug("[turn=%s] Turn cancelled (barge-in)", turn_id)
            turn_task.cancel()
            response_audio_stream.interrupt()
            response_audio_stream.finish()
            response_text_stream.finish()
            raise
        except Exception as exc:  # noqa: BLE001
            _LOGGER.exception("[turn=%s] STT processing failed: %s", turn_id, exc)
            turn_task.cancel()
            response_audio_stream.finish()
            response_text_stream.finish()
            return SpeechResult("", SpeechResultState.ERROR)
