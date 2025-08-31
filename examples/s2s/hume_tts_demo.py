# import the hume tts service from pipecat
from pipecat.services.hume import HumeTTSService

# import standard libraries for async, audio, and environment
import asyncio, wave, os
from aiohttp import ClientSession
from dotenv import load_dotenv
from pipecat.frames.frames import TTSAudioRawFrame

# load environment variables from .env file (for hume api key)
load_dotenv()  # reads .env for hume_api_key

# define the main async function
async def main():
    # create an aiohttp client session for making http requests
    async with ClientSession() as http:
        # create a hume tts service instance with the session, voice, and sample rate
        tts = HumeTTSService(aiohttp_session=http, voice_name="Kora", sample_rate=24000)
        # create a bytearray to collect pcm audio data
        pcm = bytearray()
        # run tts on a sample text and iterate over the returned frames
        async for frame in tts.run_tts("Hello from Hume TTS inside Pipecat!"):
            # check if the frame is a tts audio frame
            if isinstance(frame, TTSAudioRawFrame):
                # append the audio bytes to the pcm buffer
                pcm.extend(frame.audio)

        # write the collected pcm data to a wav file so you can listen to it
        with wave.open("out.wav", "wb") as w:
            w.setnchannels(1)      # mono audio
            w.setsampwidth(2)      # 16-bit pcm (2 bytes per sample)
            w.setframerate(24000)  # set the sample rate
            w.writeframes(pcm)     # write the audio frames

# run the main function if this script is executed directly
if __name__ == "__main__":
    asyncio.run(main())
