# GPU workers

HTTP workers that run on the GPU machine. The broker calls them; they never
call the broker.

| Worker | Port | VRAM | Source |
| --- | --- | --- | --- |
| Whisper medium (int8) | 18082 | 1.1 GB | `whisper/` |
| Whisper large-v3 (int8) | 18083 | 2.1–2.5 GB | `whisper/` |

The model runs in a child process (`whisper/isolated_engine.py`). Unloading ends
that process, so a released worker holds no video memory. A new model is admitted
when the driver reports enough free memory for its weights; set
`WHISPER_MIN_FREE_MIB` only to override that estimate.

Settings come from an env file passed with `--env`. Keep it out of Git: it holds
`AUTH_TOKEN`. `CUDA_DLL_DIR` may point at CUDA libraries from another install.

`windows/install-whisper.ps1` (elevated) registers both workers as boot tasks.

```sh
python -m unittest workers/tests/test_isolated_engine.py
python -m unittest workers/tests/test_whisper_engine.py
```
