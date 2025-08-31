# evi_sts_from_wav.py
import asyncio, os, io, json, base64, wave, math
from aiohttp import ClientSession, WSMsgType
from dotenv import load_dotenv

load_dotenv()

INPUT_WAV  = os.getenv("INPUT_WAV", "in_s2s.wav")
OUTPUT_WAV = os.getenv("OUTPUT_WAV", "in_s2s_out.wav")
HUME_API_KEY = os.getenv("HUME_API_KEY")
VOICE_ID   = os.getenv("HUME_VOICE_ID", "Ito")   # can be a library voice *name* or ID
CONFIG_ID  = os.getenv("HUME_EVI_CONFIG_ID")     # optional: if you made a saved EVI config

EVI_URL_BASE = "wss://api.hume.ai/v0/evi/chat"   # single endpoint for ASR+LLM+TTS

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

def downmix_to_mono(pcm: bytes, ch: int) -> bytes:
    if ch == 1: return pcm
    import array
    # 16-bit little-endian samples
    samples = array.array('h')
    samples.frombytes(pcm)
    left  = samples[0::2]
    right = samples[1::2]
    mono = array.array('h', [(l + r)//2 for l, r in zip(left, right)])
    return mono.tobytes()

def read_wav_pcm(path):
    with wave.open(path, "rb") as w:
        n_channels = w.getnchannels()
        sampwidth  = w.getsampwidth()
        framerate  = w.getframerate()
        n_frames   = w.getnframes()
        if sampwidth != 2:
            raise RuntimeError(f"Expected 16-bit PCM (sample width 2). Got {sampwidth} bytes/sample.")
        pcm = w.readframes(n_frames)  # raw PCM data (no header)
        return pcm, framerate, n_channels

def split_chunks(pcm: bytes, sr: int, ch: int, ms: int = 100):
    """Yield ~ms-sized chunks for live-ish streaming."""
    bytes_per_frame = 2 * ch  # 16-bit
    frames_per_chunk = int(sr * (ms / 1000.0))
    bytes_per_chunk = frames_per_chunk * bytes_per_frame
    for i in range(0, len(pcm), bytes_per_chunk):
        yield pcm[i : i + bytes_per_chunk]

async def evi_sts_from_wav():
    assert HUME_API_KEY, "Set HUME_API_KEY in your .env"

    # 1) open input wav and prepare PCM
    pcm, sample_rate, channels = read_wav_pcm(INPUT_WAV)
    pcm = downmix_to_mono(pcm, channels)
    channels = 1

    # 2) build WS URL with query params (auth + voice, config optional)
    #    You can also add verbose_transcription=true if you want interim transcripts
    qs = [f"api_key={HUME_API_KEY}", "verbose_transcription=true"]
    if VOICE_ID:  qs.append(f"voice_id={VOICE_ID}")
    if CONFIG_ID: qs.append(f"config_id={CONFIG_ID}")
    ws_url = EVI_URL_BASE + "?" + "&".join(qs)

    # 3) buffers to assemble assistant audio (decode WAV segments -> append PCM)
    out_pcm = bytearray()
    out_rate = None
    out_ch   = None
    out_width= None

    async with ClientSession() as session:
        async with session.ws_connect(ws_url, heartbeat=30) as ws:
            # 3a) declare PCM input format via Session Settings
            #     (Only needed for raw PCM. If you sent WebM/WAV chunks, you wouldn't include this.)
            #     format fields: linear16 + sample_rate + channels. :contentReference[oaicite:1]{index=1}
            # await ws.send_str(json.dumps({
            #     "type": "session_settings",
            #     "audio": {
            #         "format": "linear16",
            #         "sample_rate": sample_rate,
            #         "channels": channels
            #     }
            # }))
            await ws.send_str(json.dumps({
                "type": "session_settings",
                "audio": {
                    "type": "pcm",
                    "encoding": "linear16",
                    "sample_rate": sample_rate,
                    "channels": channels
                }
            }))



            # 3b) task: send audio_input chunks
            async def send_audio():
                for chunk in split_chunks(pcm, sample_rate, channels, ms=100):
                    if not chunk:
                        continue
                    b64 = base64.b64encode(chunk).decode("ascii")
                    await ws.send_str(json.dumps({"type": "audio_input", "data": b64}))
                    await asyncio.sleep(0)  # yield to receiver
                # done sending: just stop sending; EVI will finish turn

            # 3c) task: receive messages; collect audio_output and some text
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
                            # base64 WAV bytes; decode and append PCM frames
                            # doc: audio_output.data contains base64-encoded WAV. :contentReference[oaicite:3]{index=3}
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

            sender = asyncio.create_task(send_audio())
            receiver = asyncio.create_task(recv_messages())
            await asyncio.gather(sender, receiver)

    # 4) write the stitched assistant audio to WAV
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
        

if __name__ == "__main__":
    asyncio.run(evi_sts_from_wav())