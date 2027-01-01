# GPU workers

HTTP workers that run on the GPU machine. The broker calls them; they never
call the broker.

| Worker | Port | VRAM | Source |
| --- | --- | --- | --- |
| Whisper medium (int8) | 18082 | 1.1 GB | `whisper/` |
| Whisper large-v3 (int8) | 18083 | 2.1–2.5 GB | `whisper/` |
| GigaAM v3 (Russian) | 18080 | 0.6 GB | `whisper/gigaam_worker.py` |
| Strata server | 8096 | the whole card | `strata/serve.py` |

The model runs in a child process (`whisper/isolated_engine.py`). Unloading ends
that process, so a released worker holds no video memory. A new model is admitted
when the driver reports enough free memory for its weights; set
`WHISPER_MIN_FREE_MIB` only to override that estimate.

Settings come from an env file passed with `--env`. Keep it out of Git: it holds
`AUTH_TOKEN`. `CUDA_DLL_DIR` may point at CUDA libraries from another install.

`windows/install-workers.ps1` (elevated) registers the workers listed in a JSON
file as boot tasks. Each entry names the task, the port, the command and a
pattern that the process now on that port must match before it is stopped.

Strata is a [separate project](https://github.com/Niko1221/Strata); only its
launcher is here. It loads the model on the first request and the broker unloads
it before other GPU work.

```sh
python -m unittest workers/tests/test_isolated_engine.py
python -m unittest workers/tests/test_whisper_engine.py
```
