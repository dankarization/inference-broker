# Voice jobs

Speech recognition and speaker separation go through the same queue as the
language models. Send to `POST /v1/jobs` and poll `GET /v1/jobs/{id}`:

```json
{"source":"local-voice","profile":"voice-gigaam-v1","kind":"transcribe","external_id":"…","source_item_id":"…","payload":{"filename":"audio.ogg","audio_base64":"…"}}
```

| Profile | Worker | Settings |
| --- | --- | --- |
| `voice-wyoming-v1` | Wyoming, CPU; mono 16 kHz PCM16 WAV only | `BROKER_WYOMING_HOST`, `BROKER_WYOMING_PORT` |
| `voice-gigaam-v1` | GigaAM, Russian | `BROKER_GIGAAM_URL`, `BROKER_GIGAAM_TOKEN` |
| `voice-whisper-gpu-v1` | Whisper medium | `BROKER_WHISPER_GPU_URL`, `BROKER_WHISPER_GPU_TOKEN` |
| `voice-whisper-gpu-large-v3-v1` | Whisper large-v3 | `BROKER_WHISPER_LARGE_URL`, `BROKER_WHISPER_LARGE_TOKEN` |
| `voice-diarization-v1` | Speaker separation | `BROKER_DIARIZATION_URL`, `BROKER_DIARIZATION_TOKEN` |
| `voice-native-cpu-v1` | CPU recognition with timestamps | `BROKER_CPU_VOICE_ENABLED=1`, `BROKER_CPU_STT_URL`, `BROKER_CPU_STT_TOKEN_FILE`, `BROKER_RELEASE_REVISION` |
| `voice-contour-v1` | Tries CPU, then the GPU, then the cloud | the above and `BROKER_CLOUD_STT_*` |

Audio is up to 256 MiB after decoding, two hours of PCM (`voice-native-cpu-v1`: 8 MiB). The file name is 1–128 ASCII letters,
digits, `.`, `_` or `-`. Clients cannot choose worker addresses or models. The
completed `result` has `text` and, when the worker gives them, segments; the broker
never invents timestamps. Answers over 32 MiB are an error.

A profile without its URL and token fails; it never falls back to another one. A
worker must report the model the profile expects. GPU workers are described in
[workers/README.md](../workers/README.md).

Add `?projection=without-payload-v1` to both calls: the answer then has
`input_hash` instead of the request. Without it every poll returns the whole audio.

Sending the same job again with the same ids returns the first one. Use this after
a lost connection instead of a new id. `clients/broker_voice_client.py` does it
for you; set `BROKER_VOICE_ENABLED=1`. Audio and text are stored in the broker
database until [retention](PRODUCER_STORAGE.md) removes them.

## Contour: CPU, GPU, cloud

`voice-contour-v1` is one job for a whole recording of up to two hours:

```json
{"filename":"audio.ogg","audio_base64":"…","source_duration_seconds":2911.4,"windows_model":"large","language":"auto","response_format":"segments-v1","local_only":true}
```

- The laptop worker goes first for recordings up to 600 seconds with `medium` or
  `gigaam`. Then the CPU service takes recordings up to 600 seconds.
- `windows_model` picks the GPU model, `medium` by default.
- An explicit `language` goes only to a worker that reports support for it.
  GigaAM takes `auto` and Russian.
- The cloud is used last and only with `local_only: false`. Its settings are
  `BROKER_CLOUD_STT_TOKEN` (or `OPENAI_API_KEY`), `BROKER_CLOUD_STT_URL`,
  `BROKER_CLOUD_STT_MODEL` and `BROKER_CLOUD_STT_SEGMENTS_MODEL`.
- The next step starts only after a clear refusal. After a timeout with an unknown
  outcome the job fails, so that one recording is not processed twice.

`contour` in the result lists the steps tried and why each was skipped. A known
worker refusal, such as `gpu_memory_busy`, is kept in the job error.

## Speaker separation

Input is one mono 16 kHz FLAC named `audio.flac`, up to two hours, with
`diarization` equal to `OPTIONS` from
[`diarization_contract.py`](../broker/diarization_contract.py). The result
`stt-diarization-v1` has speaker intervals; speakers are numbered, not named, and
may overlap. The broker checks the model, its weights, the options and the hash of
the audio.

## CPU segments

`GET /v1/voice/capabilities` answers 503 until the CPU profile is configured. It
takes FLAC with `response_format: "segments-v1"`. Results without real timestamps
are an error. The CPU service has its own queue, so a failed broker job does not
prove that it stopped: check the request `broker-voice-<job id>` there before
retrying.

## Workers side by side

With `BROKER_PARALLEL_VOICE=true` every voice worker has its own lane and takes one
job at a time. Without it the broker runs one job at a time in total.

GigaAM and Whisper medium may also run on the broker's machine, see
[workers/README.md](../workers/README.md). Set `BROKER_LAPTOP_GIGAAM_URL`,
`BROKER_LAPTOP_WHISPER_URL` and the matching `_TOKEN`:

- Audio up to 5 minutes goes to the laptop, longer audio to the GPU.
- The GPU takes short audio when the laptop does not answer, when the job has
  waited 3 minutes, or when the GPU works on voice anyway.
- The laptop takes audio up to 15 minutes while the GPU worker is busy or down.
- A job that lost the laptop worker halfway is repeated on the GPU.

The video card is used in turns. A voice job for the GPU waits for the language
model job that is running; then Strata is unloaded and all GPU voice workers may
run together, up to `BROKER_VOICE_GPU_MIB` (9000 by default). Their models stay
loaded until the next language model job. Running both at once was slower: on the
RTX 3060 Qwen4 wrote 45-64 tokens a second alone, 20-40 with voice models loaded
and 9-14 while a long recording was transcribed.

## Sharing the GPU

Before a GPU voice job the broker waits until Ollama has unloaded its model by
itself and checks that the worker is idle. Then it stores a fence for this worker
in the database and uploads the audio. The fence is removed when the worker
confirms that this request is finished.

If the confirmation does not come, the fence stays, also after a restart, and no
job of this worker and no Ollama job starts until it answers. Losing the connection is not a proof that
the GPU is free. A worker must report `request_owned_release: true`, otherwise
nothing is uploaded.

While GPU voice jobs wait, each Ollama request keeps its model for at most 30
seconds afterwards instead of the usual 2–5 minutes. Such a result says so in
`_broker_residency`. The cost is an extra model load if the next text job comes
later than that.

Every run logs `voice.execution_timing` with the time spent waiting, uploading and
releasing, without audio or text.
