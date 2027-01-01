from dataclasses import dataclass


@dataclass(frozen=True)
class Profile:
    name: str
    model: str
    max_context: int
    max_output: int
    keep_alive_seconds: int
    # These are admission/dispatch limits, not caller-controlled Ollama options.
    max_concurrency: int = 1
    min_interval_seconds: int = 0
    request_timeout_seconds: int = 300
    max_images: int = 0
    max_schema_bytes: int = 0
    executor: str = "ollama"


STRATA_MODEL = "strata/qwen4-35b-a3b-ud-q4_k_m-tools"

# Server-owned execution defaults and slot/media contracts. Jobs may override
# the model and token budgets subject to target-model physical validation.
PROFILES = {
    "nextcloud-eval-qwen-64k-v1": Profile(
        "nextcloud-eval-qwen-64k-v1", "qwen3-vl:30b", 65_536, 16_384, 300,
        max_images=4, request_timeout_seconds=1800,
    ),
    # Keeps the model id OpenClaw already knows.
    "openclaw-strata-qwen4": Profile(
        "openclaw-strata-qwen4", STRATA_MODEL, 65_536, 16_384, 0,
        request_timeout_seconds=1800, max_images=16, executor="strata",
    ),
    "openclaw-unc-rvn-iq2xxs": Profile(
        "openclaw-unc-rvn-iq2xxs", "qwen3.8:unc-rvn-iq2xxs", 262_144, 16_384, 300,
        request_timeout_seconds=900,
    ),
    "openclaw-qwen3-vl-2b": Profile(
        "openclaw-qwen3-vl-2b", "qwen3-vl:2b-instruct-q4_K_M", 262_144, 2_048, 300,
        request_timeout_seconds=600, max_images=4,
    ),
    "openclaw-deepseek-ocr": Profile(
        "openclaw-deepseek-ocr", "deepseek-ocr:latest", 8_192, 2_048, 300,
        request_timeout_seconds=600, max_images=4,
    ),
    "openclaw-glm-ocr": Profile(
        "openclaw-glm-ocr", "glm-ocr:latest", 131_072, 8_192, 300,
        request_timeout_seconds=900, max_images=4,
    ),
    # Shutterstock photos stay on cloud/OmniRoute and deliberately have no
    # broker profile. Only the local video workload may acquire MAIN-PC.
    # The video lane is multimodal: one chunk arrives as base64 frames plus a
    # JSON Schema contract, so the profile admits bounded media input.
    "shutterstock-video": Profile(
        "shutterstock-video", "nemotron3:33b", 16_384, 1_024, 120,
        max_images=12, max_schema_bytes=32_768, request_timeout_seconds=600,
    ),
    # Each of these has its own source and its own payload contract in compat.py.
    "olya-vision-qwen4": Profile(
        "olya-vision-qwen4", STRATA_MODEL, 65_536, 16_384, 0,
        request_timeout_seconds=900, max_images=16, max_schema_bytes=65_536, executor="strata",
    ),
    "olya-decision-qwen4": Profile(
        "olya-decision-qwen4", STRATA_MODEL, 65_536, 8_192, 0,
        request_timeout_seconds=900, max_schema_bytes=16_384, executor="strata",
    ),
    "syncopia-memory-qwen4": Profile(
        "syncopia-memory-qwen4", STRATA_MODEL, 65_536, 8_192, 0,
        request_timeout_seconds=900, max_schema_bytes=65_536, executor="strata",
    ),
}

# Distinct scheduler lanes; model labels are not caller-controlled Ollama models.
VOICE_PROFILE_NAMES = frozenset({"voice-wyoming-v1", "voice-gigaam-v1", "voice-whisper-gpu-v1", "voice-whisper-gpu-large-v3-v1", "voice-native-cpu-v1", "voice-contour-v1", "voice-diarization-v1"})
for _name in VOICE_PROFILE_NAMES:
    PROFILES[_name] = Profile(_name, _name, 0, 0, 0, request_timeout_seconds=1800,
                             executor="voice")

OPENCLAW_PROFILE_NAMES = frozenset(name for name in PROFILES if name.startswith("openclaw-"))
OPENCLAW_PROFILES_BY_MODEL = {PROFILES[name].model: name for name in OPENCLAW_PROFILE_NAMES}


def stored_profile(name: str) -> Profile:
    """The profile of a job from the database, which may name a removed one."""
    return PROFILES.get(name) or Profile(name, name, 0, 0, 0)
