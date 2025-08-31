import asyncio
import wave
import os
import sys
from aiohttp import ClientSession
from dotenv import load_dotenv
from pipecat.services.hume import HumeTTSService
from pipecat.frames.frames import TTSAudioRawFrame
import sounddevice as sd
import numpy as np

# Deepgram SDK
from deepgram import Deepgram

load_dotenv()  # loads HUME_API_KEY and DEEPGRAM_API_KEY

# CHUNK = 1024
# FORMAT = pyaudio.paInt16
CHANNELS = 1
RATE = 16000
RECORD_SECONDS = 5

async def transcribe_deepgram(audio_bytes):
    dg = Deepgram(os.getenv("DEEPGRAM_API_KEY"))
    response = await dg.transcription.prerecorded(
        {'buffer': audio_bytes, 'mimetype': 'audio/wav'},
        {'punctuate': True, 'language': 'en'}
    )
    return response['results']['channels'][0]['alternatives'][0]['transcript']

async def record_audio():
    # Instead of recording, read from a file
    input_path = "in_s2s.wav"  # Change this to your input file path
    print(f"Reading audio from {input_path}...")
    with open(input_path, "rb") as f:
        wav_bytes = f.read()
    return wav_bytes

async def main():
    audio_bytes = await record_audio()
    transcript = await transcribe_deepgram(audio_bytes)
    print(f"Transcript: {transcript}")
    async with ClientSession() as http:
        tts = HumeTTSService(aiohttp_session=http, voice_name="Kora", sample_rate=64000)
        pcm = bytearray()
        async for frame in tts.run_tts(transcript):
            if isinstance(frame, TTSAudioRawFrame):
                pcm.extend(frame.audio)
        with wave.open("out_s2s.wav", "wb") as w:
            w.setnchannels(1)
            w.setsampwidth(2)
            w.setframerate(44000)
            w.writeframes(pcm)
    print("Speech-to-speech output written to out_s2s.wav")

if __name__ == "__main__":
    asyncio.run(main())
