"""Runtime state for persistent live-model conversations and pipeline turns."""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass
import logging
from typing import TYPE_CHECKING, Any
from uuid import uuid4

if TYPE_CHECKING:
    from homeassistant.core import Context, HomeAssistant

_LOGGER = logging.getLogger(__name__)

# Upper bound for audio buffered between the live model and Home Assistant's
# TTS consumer (~200 ms of 16 kHz 16-bit mono PCM).
AUDIO_STREAM_MAX_BUFFER_BYTES = 6400


@dataclass(slots=True)
class PipelineTurn:
    """A live-model turn waiting for later pipeline stages."""

    conversation_id: str
    user_text: str
    assistant_text: str
    audio: bytes | AudioStream
    assistant_text_stream: TextStream | None = None
    complete_conversation: bool = False


class AudioStream:
    """Buffer one live-model audio response for the TTS stage."""

    def __init__(
        self,
        on_cancel: Callable[[], None] | None = None,
        max_buffer_bytes: int = AUDIO_STREAM_MAX_BUFFER_BYTES,
        pause_before_consumer: bool = True,
    ) -> None:
        """Initialize an audio stream."""
        self._queue: asyncio.Queue[bytes | None] = asyncio.Queue()
        self._finished = False
        self._on_cancel = on_cancel
        self._max_buffer_bytes = max(1, max_buffer_bytes)
        self._buffered_bytes = 0
        self._backpressure = pause_before_consumer
        self._can_produce = asyncio.Event()
        self._can_produce.set()
        self._interrupt_callbacks: set[Callable[[], None]] = set()

    async def add_chunk(self, chunk: bytes) -> None:
        """Add one PCM audio chunk, pausing while the buffer is full."""
        if not chunk or self._finished:
            return
        while (
            self._backpressure
            and self._buffered_bytes >= self._max_buffer_bytes
            and not self._finished
        ):
            self._can_produce.clear()
            await self._can_produce.wait()
        if self._finished:
            return
        self._buffered_bytes += len(chunk)
        self._queue.put_nowait(chunk)

    def finish(self) -> None:
        """Signal that no more audio chunks will arrive."""
        if not self._finished:
            self._finished = True
            self._queue.put_nowait(None)
            self._can_produce.set()

    def interrupt(self) -> None:
        """Discard queued audio without ending the stream."""
        if self._finished:
            return

        for callback in tuple(self._interrupt_callbacks):
            callback()

        discarded_chunks = 0
        discarded_bytes = 0
        while True:
            try:
                chunk = self._queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            if chunk is not None:
                discarded_chunks += 1
                discarded_bytes += len(chunk)
        self._buffered_bytes = 0
        self._can_produce.set()
        if discarded_chunks:
            _LOGGER.debug(
                "Interrupted audio stream: discarded %d queued chunks (%d bytes)",
                discarded_chunks,
                discarded_bytes,
            )

    def subscribe_interrupt(self, callback: Callable[[], None]) -> Callable[[], None]:
        """Subscribe to discontinuities in the streamed response audio."""
        self._interrupt_callbacks.add(callback)

        def unsubscribe() -> None:
            self._interrupt_callbacks.discard(callback)

        return unsubscribe

    async def async_chunks(self) -> AsyncGenerator[bytes]:
        """Yield buffered and future PCM chunks."""
        consumed = False
        self._backpressure = True
        try:
            while (chunk := await self._queue.get()) is not None:
                self._buffered_bytes -= len(chunk)
                if self._buffered_bytes < self._max_buffer_bytes:
                    self._can_produce.set()
                yield chunk
            consumed = True
        finally:
            if not consumed and self._on_cancel is not None:
                self._on_cancel()


class TextStream:
    """Buffer one live-model response transcript for the conversation stage."""

    def __init__(self) -> None:
        """Initialize a text stream."""
        self._queue: asyncio.Queue[str | None] = asyncio.Queue()
        self._parts: list[str] = []
        self._finished = False

    @property
    def text(self) -> str:
        """Return all transcript text received so far."""
        return "".join(self._parts)

    def add_chunk(self, chunk: str) -> None:
        """Add one transcript chunk."""
        if chunk and not self._finished:
            self._parts.append(chunk)
            self._queue.put_nowait(chunk)

    def finish(self) -> None:
        """Signal that no more transcript chunks will arrive."""
        if not self._finished:
            self._finished = True
            self._queue.put_nowait(None)

    async def async_chunks(self) -> AsyncGenerator[str]:
        """Yield buffered and future transcript chunks."""
        while (chunk := await self._queue.get()) is not None:
            yield chunk


class TurnStore:
    """Keep pipeline handoffs isolated and correlate them by their text or conversation_id."""

    def __init__(self) -> None:
        """Initialize the turn store."""
        self._voice_turns: deque[PipelineTurn] = deque(maxlen=100)
        self._audio: deque[tuple[str, bytes | AudioStream]] = deque(maxlen=100)
        self._streaming_audio: deque[tuple[TextStream, AudioStream]] = deque(maxlen=100)

    def add_voice_turn(self, turn: PipelineTurn) -> None:
        """Store a voice turn for the conversation stage."""
        self._discard_stale_voice_audio()
        self._voice_turns = deque(
            (
                existing_turn
                for existing_turn in self._voice_turns
                if existing_turn.conversation_id != turn.conversation_id
            ),
            maxlen=100,
        )
        self._voice_turns.append(turn)

    def _discard_stale_voice_audio(self) -> None:
        """Discard unconsumed audio left by an earlier voice pipeline turn."""
        for _text, audio in self._audio:
            if isinstance(audio, AudioStream):
                audio.finish()
        for _text_stream, audio_stream in self._streaming_audio:
            audio_stream.finish()
        self._audio = deque(
            (
                (text, audio)
                for text, audio in self._audio
                if not isinstance(audio, AudioStream)
            ),
            maxlen=100,
        )
        self._streaming_audio.clear()

    def take_voice_turn(
        self,
        conversation_id: str,
        user_text: str = "",
    ) -> PipelineTurn | None:
        """Take the oldest completed voice turn matching conversation_id or STT transcript."""
        for index, turn in enumerate(self._voice_turns):
            if turn.conversation_id == conversation_id:
                del self._voice_turns[index]
                return turn
        for index, turn in enumerate(self._voice_turns):
            if turn.user_text == user_text:
                del self._voice_turns[index]
                return turn
        return None

    def add_audio(self, assistant_text: str, audio: bytes | AudioStream) -> None:
        """Store one response's audio for the TTS stage."""
        if audio:
            self._audio.append((assistant_text, audio))

    def take_audio(self, assistant_text: str) -> bytes | AudioStream | None:
        """Take the oldest audio response matching the TTS message."""
        for index, (text, audio) in enumerate(self._audio):
            if text == assistant_text:
                del self._audio[index]
                return audio
        return None

    def add_streaming_audio(self, text: TextStream, audio: AudioStream) -> None:
        """Store audio waiting for Home Assistant's streaming TTS input."""
        self._streaming_audio.append((text, audio))

    def take_streaming_audio(self, initial_text: str) -> AudioStream | None:
        """Take streaming audio whose transcript matches the TTS input."""
        for index, (text_stream, audio_stream) in enumerate(self._streaming_audio):
            transcript = text_stream.text
            if transcript and (
                transcript.startswith(initial_text)
                or initial_text.startswith(transcript)
            ):
                del self._streaming_audio[index]
                return audio_stream
        return None


def new_conversation_id() -> str:
    """Return an integration-owned ID when Home Assistant did not supply one."""
    return uuid4().hex


def active_pipeline_context(
    hass: HomeAssistant,
    stt_entity_id: str,
) -> tuple[str, str | None, Context | None]:
    """Resolve conversation, device, and command context for the active STT run."""
    try:
        from homeassistant.components.assist_pipeline.pipeline import (  # noqa: PLC0415
            KEY_ASSIST_PIPELINE,
            PipelineEventType,
        )

        pipeline_data = hass.data[KEY_ASSIST_PIPELINE]
        candidates: list[tuple[str, str, str | None, Context | None]] = []
        for runs in pipeline_data.pipeline_runs._pipeline_runs.values():
            for run in runs.values():
                debug = pipeline_data.pipeline_debug.get(run.pipeline.id, {}).get(
                    run.id
                )
                if debug is None:
                    continue
                conversation_id: str | None = None
                device_id = getattr(run, "_device_id", None)
                stt_started: str | None = None
                stt_ended = False
                for event in debug.events:
                    if event.type == PipelineEventType.RUN_START and event.data:
                        conversation_id = event.data.get("conversation_id")
                    elif event.type == PipelineEventType.STT_START:
                        stt_started = (
                            event.timestamp
                            if event.data and event.data.get("engine") == stt_entity_id
                            else None
                        )
                        stt_ended = False
                    elif event.type in (
                        PipelineEventType.STT_END,
                        PipelineEventType.RUN_END,
                        PipelineEventType.ERROR,
                    ):
                        stt_ended = True
                if conversation_id and stt_started and not stt_ended:
                    candidates.append(
                        (
                            stt_started,
                            conversation_id,
                            device_id,
                            getattr(run, "context", None),
                        )
                    )

        if candidates:
            candidates.sort(key=lambda c: c[0])
            _, conversation_id, device_id, context = candidates[-1]
            return conversation_id, device_id, context
    except Exception:  # noqa: BLE001
        _LOGGER.debug("Could not inspect active pipeline context", exc_info=True)
    return new_conversation_id(), None, None
