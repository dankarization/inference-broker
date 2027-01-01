"""Small fixtures shared by the queue tests."""
from broker.qwen_budget import CONTRACT

# Two kept profiles that accept any source. OCR has the smallest context, so it
# also fits when a test overrides the model.
TEXT = "openclaw-unc-rvn-iq2xxs"
OCR = "openclaw-deepseek-ocr"
TEXT_MODEL, OCR_MODEL = "qwen3.8:unc-rvn-iq2xxs", "deepseek-ocr:latest"
VIDEO = "shutterstock-video"  # takes producer storage; name of both the profile and its source
ANSWER = {"done": True, "message": {"role": "assistant", "content": "ok"}}


def chat(text="test", **fields):
    return {"messages": [{"role": "user", "content": text}], **fields}


def video(text="test"):
    return {"prompt": text, "images": ["aGVsbG8="], "format": {}}


def resident(model):
    """One /api/ps entry with everything the Nextcloud lane checks."""
    return {"name": model, "size": 1, "size_vram": 1,
            "digest": CONTRACT["model_digest"], "context_length": CONTRACT["options"]["num_ctx"],
            "details": {"quantization_level": CONTRACT["quantization"]}}


class FakeStrata:
    def __init__(self, calls):
        self.calls = calls

    def loaded(self):
        return True

    def release(self):
        pass

    def run(self, kind, request, timeout):
        self.calls.append(("run", kind, request))
        return {**ANSWER, "model": request["model"]}
