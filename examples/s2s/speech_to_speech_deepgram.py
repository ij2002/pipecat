# import required modules for async, audio, environment, and api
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

# import deepgram sdk for speech-to-text
from deepgram import Deepgram

# load environment variables for api keys
load_dotenv()  # loads hume_api_key and deepgram_api_key

# audio config
CHANNELS = 1
RATE = 16000
RECORD_SECONDS = 5

# async function to transcribe audio using deepgram
async def transcribe_deepgram(audio_bytes):
    # create deepgram client with api key
    dg = Deepgram(os.getenv("DEEPGRAM_API_KEY"))
    # send audio bytes for transcription
    response = await dg.transcription.prerecorded(
        {'buffer': audio_bytes, 'mimetype': 'audio/wav'},
        {'punctuate': True, 'language': 'en'}
    )
    # extract transcript from response
    return response['results']['channels'][0]['alternatives'][0]['transcript']

# async function to get audio bytes from a file (instead of mic)
async def record_audio():
    input_path = "in_s2s.wav"  # input wav file path
    print(f"reading audio from {input_path}...")
    with open(input_path, "rb") as f:
        wav_bytes = f.read()
    return wav_bytes

# main async function for speech-to-speech
async def main():
    # get audio bytes from file
    audio_bytes = await record_audio()
    # transcribe using deepgram
    transcript = await transcribe_deepgram(audio_bytes)
    print(f"transcript: {transcript}")
    # create aiohttp session for hume tts
    async with ClientSession() as http:
        # create hume tts service with session, voice, and sample rate
        tts = HumeTTSService(aiohttp_session=http, voice_name="Kora", sample_rate=64000)
        pcm = bytearray()
        # run tts on the transcript and collect audio frames
        async for frame in tts.run_tts(transcript):
            if isinstance(frame, TTSAudioRawFrame):
                pcm.extend(frame.audio)
        # write the output audio to a wav file
        with wave.open("out_s2s.wav", "wb") as w:
            w.setnchannels(1)      # mono
            w.setsampwidth(2)      # 16-bit
            w.setframerate(44000)  # output sample rate
            w.writeframes(pcm)
    print("speech-to-speech output written to out_s2s.wav")

# run the main function if this script is executed directly
if __name__ == "__main__":
    asyncio.run(main())
