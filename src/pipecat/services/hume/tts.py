import os
import json
import base64
from typing import AsyncGenerator, Optional

from aiohttp import ClientSession
from pipecat.services.tts_service import TTSService
from pipecat.frames.frames import TTSAudioRawFrame

# Hume TTS streaming endpoint
HUME_TTS_STREAM_URL = "https://api.hume.ai/v0/tts/stream/json"

class HumeTTSService(TTSService):
    """
    Hume Octave TTS over HTTP streaming JSON.

    Auth:
      - API key via X-Hume-Api-Key header (server-side usage).
    Audio:
      - Request PCM so we can yield TTSAudioRawFrame straight to transports.
    """
    def __init__(
        self,
        *,
        api_key: Optional[str] = None,
        aiohttp_session: ClientSession,
        voice_name: Optional[str] = None,     # e.g., "Male English Actor" or your own saved voice
        sample_rate: int = 24000,
        aggregate_sentences: Optional[bool] = True,
        **kwargs,
    ):
        # Call parent constructor
        super().__init__(aggregate_sentences=aggregate_sentences, **kwargs)
        # Use provided API key or from environment
        self.api_key = api_key or os.getenv("HUME_API_KEY")
        if not self.api_key:
            raise RuntimeError("HUME_API_KEY is required")
        self._session = aiohttp_session
        self.voice_name = voice_name
        self._sample_rate = sample_rate  # Store sample rate as private variable

    async def run_tts(self, text: str) -> AsyncGenerator:
        """
        Stream PCM chunks via /v0/tts/stream/json and yield TTSAudioRawFrame.
        We set strip_headers=true so concatenation forms a single file (avoids glitches).
        """
        headers = {
            "X-Hume-Api-Key": self.api_key,
            "Content-Type": "application/json",
        }

        # Build the payload for the TTS request
        payload = {
            "utterances": [
                (
                    {"text": text, "voice": {"name": self.voice_name, "provider": "HUME_AI"}}
                    if self.voice_name
                    else {"text": text}
                )
            ],
            "format": {"type": "pcm", "sample_rate": self.sample_rate},  # PCM output
            "num_generations": 1,
            "split_utterances": True,
            "strip_headers": True,  # Ensures output is a single logical file
            "instant_mode": bool(self.voice_name),  # ultra-low latency if you specify a voice
        }

        print("[HumeTTSService] Payload:", json.dumps(payload, indent=2))

        # Make the POST request to the Hume TTS endpoint
        async with self._session.post(HUME_TTS_STREAM_URL, headers=headers, json=payload) as resp:
            try:
                resp.raise_for_status()
            except Exception as e:
                # Print error response for debugging
                text = await resp.text()
                print(f"[HumeTTSService] Error response: {text}")
                raise
            # Stream the response content
            async for raw in resp.content:
                line = raw.decode("utf-8").strip()
                if not line:
                    continue
                # Some servers send keep-alives/newlines; guard parsing
                try:
                    chunk = json.loads(line)
                except Exception:
                    continue

                b64 = chunk.get("audio")
                if not b64:
                    continue

                # Hume returns base64 audio for each chunk; with strip_headers=true this is one logical file
                pcm_bytes = base64.b64decode(b64)
                # Yield a TTSAudioRawFrame for each chunk
                yield TTSAudioRawFrame(audio=pcm_bytes, sample_rate=self.sample_rate, num_channels=1)
