# `live_mic_speaker_evi.py` — Script Summary

## What this script is for
- Runs a **Speech → (EVI ASR/LLM) → Speech** pipeline entirely through **Hume EVI** over **WebSocket** using a **local WAV file** as input (no mic required).
- Collects the **recognized user transcript** and the **assistant’s textual reply**, and stitches the **assistant’s TTS audio** into a single WAV file.

## Inputs & Config (from `.env`)
- **`INPUT_WAV`** (default `in_s2s.wav`): 16-bit PCM WAV you provide.  
- **`OUTPUT_WAV`** (default `in_s2s_out.wav`): file to write the assistant’s audio reply.  
- **`HUME_API_KEY`**: required for EVI auth.  
- **`HUME_VOICE_ID`** (default `Ito`): Hume library voice name or ID.  
- **`HUME_EVI_CONFIG_ID`** (optional): saved EVI configuration to apply.  

## Key endpoint
- `wss://api.hume.ai/v0/evi/chat` — single WS endpoint that handles **ASR + LLM + TTS**.  
- Query params include `api_key`, `voice_id`, optionally `config_id`, and `verbose_transcription=true` to get interim/final transcripts.

## Step-by-step flow
1. **Load env + constants.**
2. **Read input WAV** with `wave`:
   - Validates **16-bit PCM** (`sampwidth == 2`), grabs `sample_rate`, `channels`, raw `pcm`.
3. **Downmix to mono** if needed (averages L/R to a single channel).
4. **Open WebSocket** to EVI (`heartbeat=30s`) with the chosen voice/config flags.
5. **Declare input audio format** via a `session_settings` message:
   ```json
   {
     "type": "session_settings",
     "audio": {
       "type": "pcm",
       "encoding": "linear16",
       "sample_rate": <sr>,
       "channels": 1
     }
   }
   ```
6. **Start two asyncio tasks**:
   - **Sender (`send_audio`)**:
     - Splits PCM into ~**100 ms** chunks (`split_chunks`), base64-encodes each, sends as:
       ```json
       { "type": "audio_input", "data": "<b64>" }
       ```
   - **Receiver (`recv_messages`)**:
     - Parses incoming JSON by `type`:
       - `user_message` / `user_message_delta`: collect recognized **user text**.
       - `assistant_message` / `assistant_message_delta`: collect **assistant text**.
       - `audio_output`: receives **base64-encoded WAV fragments**; decodes, extracts and appends PCM frames; captures **output rate/channels/width** from the first fragment.
       - `assistant_end`: signals the turn is complete.
       - `error`: raises a `RuntimeError` with the payload.
7. **Finish & write output WAV**:
   - If audio was received, writes `OUTPUT_WAV` with detected `out_rate`, `out_ch`, `out_width` and the concatenated PCM.
   - Prints the assembled **User transcript** and **Assistant reply** to stdout.
   - If no audio came back, logs **“No audio_output received from EVI.”**

## Helper utilities inside
- **`extract_text_from_message`**: robustly flattens text from different EVI message shapes (string, dict with `content`/`text`, list of parts).
- **`downmix_to_mono`**: averages 16-bit stereo samples to mono.
- **`split_chunks`**: computes byte-exact chunk sizes for ~N ms streaming.
- **`read_wav_pcm`**: enforces 16-bit WAV and returns raw PCM + audio params.

## Important behaviors / assumptions
- **No resampling**: the script uses the WAV’s existing sample rate; you declare that in `session_settings`. (Good if your file already matches EVI expectations.)
- **Streaming-like**: Even though the source is a file, audio is sent in **100 ms** bursts to mimic live streaming.
- **Voice selection**: Defaults to the Hume **Ito** voice; can be changed via name or voice ID.
- **Transcripts**: `verbose_transcription=true` enables deltas; user/assistant text is concatenated at the end for logging.

## Error conditions you already guard for
- **Non-16-bit WAV** → throws with a clear message.
- **EVI returns an `error` message** → raises `RuntimeError`.
- **WS closures/errors** are handled by breaking the receive loop.
