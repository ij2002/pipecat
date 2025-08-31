# this script demonstrates a speech-to-speech pipeline using hume's evi (asr+llm+tts) api
# it takes a wav file as input, sends audio to hume, and writes the assistant's reply to a wav file
# all configuration is loaded from environment variables or defaults
# detailed, lowercase comments are provided throughout for clarity

import asyncio, os, io, json, base64, wave, math
from aiohttp import ClientSession, WSMsgType
from dotenv import load_dotenv

# load environment variables from .env file if present
load_dotenv()

# input wav file path (16-bit pcm, mono or stereo)
INPUT_WAV  = os.getenv("INPUT_WAV", "in_s2s.wav")
# output wav file path for assistant's reply
OUTPUT_WAV = os.getenv("OUTPUT_WAV", "in_s2s_out.wav")
# hume api key (required)
HUME_API_KEY = os.getenv("HUME_API_KEY")
# voice id or name for tts (optional, default: Ito)
VOICE_ID   = os.getenv("HUME_VOICE_ID", "Ito")
# evi config id (optional, for custom evi configs)
CONFIG_ID  = os.getenv("HUME_EVI_CONFIG_ID")

# base url for hume evi websocket endpoint
EVI_URL_BASE = "wss://api.hume.ai/v0/evi/chat"

# extract text from a hume message (handles various message formats)
def extract_text_from_message(data: dict) -> str:
    msg = data.get("message")
    if isinstance(msg, str):
        return msg
    if isinstance(msg, dict):
        content = msg.get("content")
        if isinstance(content, str):
            return content
        if isinstance(content, list):
            parts = []
            for item in content:
                if isinstance(item, str):
                    parts.append(item)
                elif isinstance(item, dict):
                    if isinstance(item.get("text"), str):
                        parts.append(item["text"])
                    elif isinstance(item.get("content"), str):
                        parts.append(item["content"])
            return " ".join(parts)
    return ""

# downmix stereo pcm to mono (16-bit little-endian)
def downmix_to_mono(pcm: bytes, ch: int) -> bytes:
    if ch == 1: return pcm
    import array
    samples = array.array('h')
    samples.frombytes(pcm)
    left  = samples[0::2]
    right = samples[1::2]
    mono = array.array('h', [(l + r)//2 for l, r in zip(left, right)])
    return mono.tobytes()

# read wav file and return pcm bytes, sample rate, and channel count
def read_wav_pcm(path):
    with wave.open(path, "rb") as w:
        n_channels = w.getnchannels()
        sampwidth  = w.getsampwidth()
        framerate  = w.getframerate()
        n_frames   = w.getnframes()
        if sampwidth != 2:
            raise RuntimeError(f"Expected 16-bit PCM (sample width 2). Got {sampwidth} bytes/sample.")
        pcm = w.readframes(n_frames)
        return pcm, framerate, n_channels

# split pcm into ~ms-sized chunks for streaming to websocket
def split_chunks(pcm: bytes, sr: int, ch: int, ms: int = 100):
    bytes_per_frame = 2 * ch  # 16-bit
    frames_per_chunk = int(sr * (ms / 1000.0))
    bytes_per_chunk = frames_per_chunk * bytes_per_frame
    for i in range(0, len(pcm), bytes_per_chunk):
        yield pcm[i : i + bytes_per_chunk]

# main coroutine: run evi speech-to-speech from wav file
async def evi_sts_from_wav():
    # ensure api key is set
    assert HUME_API_KEY, "Set HUME_API_KEY in your .env"

    # open input wav and prepare pcm data
    pcm, sample_rate, channels = read_wav_pcm(INPUT_WAV)
    pcm = downmix_to_mono(pcm, channels)
    channels = 1

    # build websocket url with query params (api key, voice, config, verbose transcription)
    qs = [f"api_key={HUME_API_KEY}", "verbose_transcription=true"]
    if VOICE_ID:  qs.append(f"voice_id={VOICE_ID}")
    if CONFIG_ID: qs.append(f"config_id={CONFIG_ID}")
    ws_url = EVI_URL_BASE + "?" + "&".join(qs)

    # buffers to collect assistant audio output (pcm) and transcript text
    out_pcm = bytearray()
    out_rate = None
    out_ch   = None
    out_width= None

    async with ClientSession() as session:
        async with session.ws_connect(ws_url, heartbeat=30) as ws:
            # send session settings to declare input audio format (pcm, linear16, sample rate, channels)
            await ws.send_str(json.dumps({
                "type": "session_settings",
                "audio": {
                    "type": "pcm",
                    "encoding": "linear16",
                    "sample_rate": sample_rate,
                    "channels": channels
                }
            }))

            # task: send audio_input chunks to websocket
            async def send_audio():
                for chunk in split_chunks(pcm, sample_rate, channels, ms=100):
                    if not chunk:
                        continue
                    b64 = base64.b64encode(chunk).decode("ascii")
                    await ws.send_str(json.dumps({"type": "audio_input", "data": b64}))
                    await asyncio.sleep(0)  # yield to receiver
                # done sending: just stop sending; evi will finish turn

            # task: receive messages from websocket; collect audio_output and transcripts
            assistant_text = []
            user_text = []
            async def recv_messages():
                nonlocal out_rate, out_ch, out_width
                async for msg in ws:
                    if msg.type == WSMsgType.TEXT:
                        try:
                            data = json.loads(msg.data)
                        except Exception:
                            continue
                        mtype = data.get("type")
                        if mtype == "chat_metadata":
                            pass
                        elif mtype in ("user_message", "user_message_delta"):
                            text = extract_text_from_message(data)
                            if text:
                                user_text.append(text)
                        elif mtype in ("assistant_message", "assistant_message_delta"):
                            text = extract_text_from_message(data)
                            if text:
                                assistant_text.append(text)
                        elif mtype == "audio_output":
                            # decode base64 wav bytes and append pcm frames
                            b = base64.b64decode(data.get("data", ""))
                            with wave.open(io.BytesIO(b), "rb") as w:
                                if out_rate is None:
                                    out_rate  = w.getframerate()
                                    out_ch    = w.getnchannels()
                                    out_width = w.getsampwidth()
                                out_pcm.extend(w.readframes(w.getnframes()))
                        elif mtype == "assistant_end":
                            # turn finished
                            return
                        elif mtype == "error":
                            raise RuntimeError(f"EVI error: {data}")
                            print("EVI message:", data)
                    elif msg.type in (WSMsgType.CLOSE, WSMsgType.CLOSING, WSMsgType.CLOSED, WSMsgType.ERROR):
                        break

            # run sender and receiver tasks concurrently
            sender = asyncio.create_task(send_audio())
            receiver = asyncio.create_task(recv_messages())
            await asyncio.gather(sender, receiver)

    # write the stitched assistant audio to output wav file
    if out_rate and out_width and out_ch and out_pcm:
        with wave.open(OUTPUT_WAV, "wb") as w:
            w.setnchannels(out_ch)
            w.setsampwidth(out_width)
            w.setframerate(out_rate)
            w.writeframes(out_pcm)
        print(f"Wrote assistant reply to {OUTPUT_WAV}")
        print("User transcript:", " ".join(s for s in user_text if isinstance(s, str)))
        print("Assistant reply:", " ".join(s for s in assistant_text if isinstance(s, str)))
    else:
        print("No audio_output received from EVI.")
        
# entry point: run the main coroutine
if __name__ == "__main__":
    asyncio.run(evi_sts_from_wav())