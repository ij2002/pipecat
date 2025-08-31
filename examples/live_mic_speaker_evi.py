import os, io, json, base64, wave, threading, queue, asyncio, sys
from urllib.parse import quote_plus

import sounddevice as sd
from aiohttp import ClientSession, WSMsgType
from dotenv import load_dotenv

load_dotenv()

# ── EVI config
HUME_API_KEY = os.getenv("HUME_API_KEY")
VOICE_ID     = os.getenv("HUME_VOICE_ID", "Ito")
CONFIG_ID    = os.getenv("HUME_EVI_CONFIG_ID")
GREETING     = os.getenv("EVI_GREETING", "")

# ── Audio config
INPUT_SR     = int(os.getenv("MIC_SAMPLE_RATE", "16000"))
INPUT_CH     = 1
CHUNK_MS     = 100

# ── Device overrides (optional): index like "2" or name substring like "USB" / "pulse"
IN_DEV_ENV   = os.getenv("SD_INPUT_DEVICE")
OUT_DEV_ENV  = os.getenv("SD_OUTPUT_DEVICE")

EVI_URL_BASE = "wss://api.hume.ai/v0/evi/chat"

assert HUME_API_KEY, "Set HUME_API_KEY in your .env"

mic_q  = queue.Queue(maxsize=32)
play_q = queue.Queue(maxsize=64)

play_params_ready = threading.Event()
play_sr = None
play_ch = None
out_device_index = None

def pick_device(name_or_index: str | None, want_input: bool):
    """Return (index, device_dict) or (None, None) if none found."""
    try:
        devices = sd.query_devices()
    except Exception as e:
        print(f"[audio] PortAudio can’t list devices: {e}", file=sys.stderr)
        return None, None

    if name_or_index:
        # index override
        try:
            idx = int(name_or_index)
            if 0 <= idx < len(devices):
                dev = devices[idx]
                ok = (dev['max_input_channels'] > 0) if want_input else (dev['max_output_channels'] > 0)
                return (idx, dev) if ok else (None, None)
        except ValueError:
            # substring match on name
            pick = None
            for i, d in enumerate(devices):
                if name_or_index.lower() in str(d['name']).lower():
                    if want_input and d['max_input_channels'] > 0:
                        pick = (i, d); break
                    if not want_input and d['max_output_channels'] > 0:
                        pick = (i, d); break
            if pick:
                return pick

    # fallback: first device with channels
    for i, d in enumerate(devices):
        if want_input and d['max_input_channels'] > 0:
            return i, d
        if not want_input and d['max_output_channels'] > 0:
            return i, d
    return None, None

def require_devices():
    in_idx, in_dev = pick_device(IN_DEV_ENV, want_input=True)
    out_idx, out_dev = pick_device(OUT_DEV_ENV, want_input=False)

    if in_idx is None or out_idx is None:
        # print a helpful table
        try:
            devices = sd.query_devices()
            lines = ["\n[audio] No usable device found. Available devices:"]
            for i, d in enumerate(devices):
                lines.append(
                    f"  {i:2d}: {d['name']}  "
                    f"in={d['max_input_channels']} out={d['max_output_channels']}"
                )
            print("\n".join(lines), file=sys.stderr)
            print(
                "\nSet SD_INPUT_DEVICE / SD_OUTPUT_DEVICE to an index or name substring, "
                "e.g. SD_INPUT_DEVICE=pulse or SD_OUTPUT_DEVICE=3\n", file=sys.stderr
            )
        except Exception as e:
            print(f"[audio] Also failed listing devices: {e}", file=sys.stderr)
        sys.exit(1)

    # set global defaults for convenience
    sd.default.device = (in_idx, out_idx)
    return in_idx, in_dev, out_idx, out_dev

def mic_callback(indata, frames, time, status):
    if status:
        # underrun/overrun warnings; safe to ignore or print
        pass
    mic_q.put(bytes(indata), block=False)

def playback_thread():
    play_params_ready.wait()
    with sd.RawOutputStream(
        samplerate=play_sr,
        channels=play_ch,
        dtype='int16',
        blocksize=int(play_sr * 0.1) * play_ch,  # ~100ms
        device=sd.default.device[1],             # output device index
    ) as out:
        while True:
            data = play_q.get()
            if data is None:
                break
            out.write(data)

async def send_mic(ws):
    loop = asyncio.get_running_loop()
    while True:
        chunk = await loop.run_in_executor(None, mic_q.get)
        await ws.send_str(json.dumps({
            "type": "audio_input",
            "data": base64.b64encode(chunk).decode("ascii")
        }))

async def run():
    in_idx, in_dev, out_idx, out_dev = require_devices()
    print(f"[audio] Using input  ({in_idx}): {in_dev['name']}")
    print(f"[audio] Using output ({out_idx}): {out_dev['name']}")

    qs = [f"api_key={quote_plus(HUME_API_KEY)}", "verbose_transcription=true"]
    if VOICE_ID:  qs.append(f"voice_id={quote_plus(VOICE_ID)}")
    if CONFIG_ID: qs.append(f"config_id={quote_plus(CONFIG_ID)}")
    ws_url = EVI_URL_BASE + "?" + "&".join(qs)

    t_play = threading.Thread(target=playback_thread, daemon=True)
    t_play.start()

    blocksize = int(INPUT_SR * (CHUNK_MS / 1000.0)) * INPUT_CH
    with sd.RawInputStream(
        samplerate=INPUT_SR,
        channels=INPUT_CH,
        dtype='int16',
        blocksize=blocksize,
        callback=mic_callback,
        device=sd.default.device[0],  # input device index
    ):
        async with ClientSession() as session:
            async with session.ws_connect(ws_url, heartbeat=30) as ws:
                # tell EVI our mic format
                await ws.send_str(json.dumps({
                    "type": "session_settings",
                    "audio": {
                        "type": "pcm",
                        "encoding": "linear16",
                        "sample_rate": INPUT_SR,
                        "channels": INPUT_CH
                    }
                }))

                if GREETING.strip():
                    await ws.send_str(json.dumps({"type": "assistant_input", "text": GREETING.strip()}))
                    await ws.send_str(json.dumps({"type": "assistant_end"}))

                sender = asyncio.create_task(send_mic(ws))

                try:
                    async for msg in ws:
                        if msg.type != WSMsgType.TEXT:
                            continue
                        data = json.loads(msg.data)
                        t = data.get("type")

                        if t == "audio_output":
                            b = base64.b64decode(data.get("data", ""))
                            with wave.open(io.BytesIO(b), "rb") as w:
                                rate, ch, width = w.getframerate(), w.getnchannels(), w.getsampwidth()
                                pcm = w.readframes(w.getnframes())
                            global play_sr, play_ch
                            if play_sr is None:
                                play_sr, play_ch = rate, ch
                                play_params_ready.set()
                            play_q.put(pcm)

                        elif t == "error":
                            raise RuntimeError(f"EVI error: {data}")
                finally:
                    sender.cancel()
                    play_q.put(None)

if __name__ == "__main__":
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass
