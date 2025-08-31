from pipecat.services.hume import HumeTTSService

import asyncio, wave, os
from aiohttp import ClientSession
from dotenv import load_dotenv
from pipecat.frames.frames import TTSAudioRawFrame

load_dotenv()  # reads .env for HUME_API_KEY

async def main():
    async with ClientSession() as http:
        tts = HumeTTSService(aiohttp_session=http, voice_name="Kora", sample_rate=24000)
        pcm = bytearray()
        async for frame in tts.run_tts("Hello from Hume TTS inside Pipecat!"):
            if isinstance(frame, TTSAudioRawFrame):
                pcm.extend(frame.audio)

        # write a quick WAV so you can hear it
        with wave.open("out.wav", "wb") as w:
            w.setnchannels(1)
            w.setsampwidth(2)   # 16-bit PCM
            w.setframerate(24000)
            w.writeframes(pcm)

if __name__ == "__main__":
    asyncio.run(main())
