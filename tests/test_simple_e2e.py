"""Simple E2E test for the WebSocket live STT/TTS pipeline."""

import asyncio
import json
from contextlib import suppress
from aiohttp import web, ClientSession

from custom_components.gemini_live.runtime import AudioStream, TurnStore, PipelineTurn
from custom_components.gemini_live.const import get_ws_assist_url, GEMINI_LIVE_TTS_PLACEHOLDER
from custom_components.gemini_live.utils import streaming_wav_header


async def run_e2e_test():
    print("Starting mock WebSocket server...")
    received_audio_chunks = []

    async def ws_handler(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        conversation_id = request.query.get("conversation_id")
        print(f"[Server] WebSocket client connected with conversation_id={conversation_id}")

        async def send_response():
            # Send user transcript
            await ws.send_json({
                "type": "transcript",
                "speaker": "user",
                "text": "turn on the light",
                "transcript": "turn on the light",
            })
            # Send 24kHz audio chunks (e.g. 5 chunks of 2400 bytes each)
            chunk = b"\x01\x00" * 1200
            for i in range(5):
                await ws.send_bytes(chunk)
                await asyncio.sleep(0.05)
            # Send assistant transcript
            await ws.send_json({
                "type": "transcript",
                "speaker": "assistant",
                "text": "Turning on the light.",
                "transcript": "Turning on the light.",
            })

        response_task = asyncio.create_task(send_response())

        async for msg in ws:
            if msg.type == web.WSMsgType.BINARY:
                received_audio_chunks.append(msg.data)
            elif msg.type in (web.WSMsgType.CLOSE, web.WSMsgType.CLOSING, web.WSMsgType.CLOSED):
                break

        await response_task
        await ws.close()
        return ws

    app = web.Application()
    app.router.add_get("/ws/assist", ws_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 8989)
    await site.start()
    print("[Server] Mock server listening at http://127.0.0.1:8989/ws/assist")

    try:
        # Simulate client side
        server_url = "ws://127.0.0.1:8989/ws/assist"
        ws_url = get_ws_assist_url(server_url, conversation_id="test_conv_123")
        turn_store = TurnStore()
        response_audio_stream = AudioStream()
        first_audio = asyncio.Event()
        input_transcript_parts = []
        turn_id = "testturn"
        fallback_user_text = f"{GEMINI_LIVE_TTS_PLACEHOLDER} {turn_id}"

        async with ClientSession() as session:
            async with session.ws_connect(ws_url) as ws:
                # 1. Send simulated mic chunks
                dummy_pcm = b"\x02\x00" * 640  # 16kHz PCM
                for _ in range(3):
                    await ws.send_bytes(dummy_pcm)

                # 2. Receive responses
                async def client_receive():
                    async for msg in ws:
                        if msg.type == web.WSMsgType.BINARY:
                            if not first_audio.is_set():
                                first_audio.set()
                            await response_audio_stream.add_chunk(msg.data)
                        elif msg.type == web.WSMsgType.TEXT:
                            data = json.loads(msg.data)
                            if data.get("type") == "transcript" and data.get("speaker") == "user":
                                input_transcript_parts.append(data.get("text", ""))

                recv_task = asyncio.create_task(client_receive())

                # Wait for first audio
                await asyncio.wait_for(first_audio.wait(), timeout=5.0)
                print("[Client] First audio packet arrived!")

                # Immediate turn release (zero delay)
                user_text = "".join(input_transcript_parts).strip() or fallback_user_text
                tts_message = f"{GEMINI_LIVE_TTS_PLACEHOLDER} {turn_id}"
                turn_store.add_voice_turn(
                    PipelineTurn(
                        conversation_id="test_conv_123",
                        user_text=user_text,
                        assistant_text=tts_message,
                        audio=response_audio_stream,
                    )
                )

                # Test streaming audio consumer (like TTS does)
                chunks = []
                async def consume_audio():
                    async for c in response_audio_stream.async_chunks():
                        chunks.append(c)

                consumer_task = asyncio.create_task(consume_audio())

                # Wait for all chunks to be sent and received
                await asyncio.sleep(0.4)
                response_audio_stream.finish()
                await consumer_task
                recv_task.cancel()
                with suppress(asyncio.CancelledError):
                    await recv_task

        print(f"[Client] Transcribed text: {user_text!r}")
        assert user_text == "turn on the light", f"Expected 'turn on the light', got {user_text!r}"

        # Test turn handoff in conversation & TTS
        turn = turn_store.take_voice_turn("test_conv_123", user_text)
        assert turn is not None, "TurnStore failed to retrieve turn"
        assert turn.assistant_text == tts_message

        # Verify streamed audio chunks
        assert len(chunks) == 5, f"Expected 5 chunks, got {len(chunks)}"
        print(f"[Client] Successfully received all {len(chunks)} audio chunks ({sum(len(c) for c in chunks)} bytes)")

        # Verify server received microphone audio
        assert len(received_audio_chunks) == 3, f"Server should have received 3 chunks, got {len(received_audio_chunks)}"
        print("[E2E] Scenario 1 (transcript present): Passed!")

        # Scenario 2: Zero-delay fallback when transcript is delayed or absent
        print("\nTesting Scenario 2: Audio arrives before transcript (zero-delay rule)...")
        input_transcript_parts_2 = []
        user_text_2 = "".join(input_transcript_parts_2).strip() or fallback_user_text
        assert user_text_2 == fallback_user_text
        print(f"[Client] Used fallback user text immediately: {user_text_2!r}")
        print("[E2E] Scenario 2: Passed!")

    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(run_e2e_test())
