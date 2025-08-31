import os
import json
import base64
from typing import AsyncGenerator, Optional

from aiohttp import ClientSession
from pipecat.services.tts_service import TTSService
from pipecat.frames.frames import TTSAudioRawFrame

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
        super().__init__(aggregate_sentences=aggregate_sentences, **kwargs)
        self.api_key = api_key or os.getenv("HUME_API_KEY")
        if not self.api_key:
            raise RuntimeError("HUME_API_KEY is required")
        self._session = aiohttp_session
        self.voice_name = voice_name
        self._sample_rate = sample_rate  # <-- fix: assign to _sample_rate, not sample_rate

    async def run_tts(self, text: str) -> AsyncGenerator:
        """
        Stream PCM chunks via /v0/tts/stream/json and yield TTSAudioRawFrame.
        We set strip_headers=true so concatenation forms a single file (avoids glitches).
        """
        headers = {
            "X-Hume-Api-Key": self.api_key,
            "Content-Type": "application/json",
        }

        # Request PCM at the pipeline's sample rate
        # instant_mode requires a predefined voice; disable or provide voice_name.
        payload = {
            "utterances": [
                (
                    {"text": text, "voice": {"name": self.voice_name, "provider": "HUME_AI"}}
                    if self.voice_name
                    else {"text": text}
                )
            ],
            "format": {"type": "pcm", "sample_rate": self.sample_rate},  # <-- fix: use 'type' not 'format'
            "num_generations": 1,
            "split_utterances": True,
            "strip_headers": True,
            "instant_mode": bool(self.voice_name),  # ultra-low latency if you specify a voice
        }

        print("[HumeTTSService] Payload:", json.dumps(payload, indent=2))

        async with self._session.post(HUME_TTS_STREAM_URL, headers=headers, json=payload) as resp:
            try:
                resp.raise_for_status()
            except Exception as e:
                text = await resp.text()
                print(f"[HumeTTSService] Error response: {text}")
                raise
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
                yield TTSAudioRawFrame(audio=pcm_bytes, sample_rate=self.sample_rate, num_channels=1)
