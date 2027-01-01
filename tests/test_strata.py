import json
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from broker.profiles import PROFILES
from broker.qwen_budget import PROFILE as QWEN64_PROFILE
from broker.service import Broker, SourcePolicy
from broker.strata import (NEXTCLOUD_CONTRACT, SERVER_MODEL, StrataError, StrataHTTP,
                           from_openai, stray_words, take_nextcloud, to_openai,
                           window_faults)
from test_broker import FakeOllama, FakeWol
from support import TEXT, chat

MODEL = PROFILES["openclaw-strata-qwen4"].model
PNG, JPEG = "iVBORw0KGgoAAAANSUhEUgAA", "/9j/4AAQSkZJRgABAQAAAQAB"


def answer(reason="stop", **message):
    return {"choices": [{"finish_reason": reason, "message": {"role": "assistant", "content": "hi", **message}}],
            "usage": {"prompt_tokens": 7, "completion_tokens": 3}}


class TranslationTests(unittest.TestCase):
    def test_images_options_thinking_and_schema(self):
        body = to_openai("generate", {
            "model": MODEL, "prompt": "what?", "images": [PNG, JPEG], "system": "be brief", "think": True,
            "format": {"type": "object"}, "options": {"num_predict": 9, "num_ctx": 65536, "temperature": 0}})
        self.assertEqual(body["messages"][0], {"role": "system", "content": "be brief"})
        parts = body["messages"][1]["content"]
        self.assertEqual([part["type"] for part in parts], ["image_url", "image_url", "text"])
        self.assertTrue(parts[0]["image_url"]["url"].startswith("data:image/png;base64,iVBOR"))
        self.assertTrue(parts[1]["image_url"]["url"].startswith("data:image/jpeg;base64,/9j/"))
        self.assertEqual((body["max_tokens"], body["temperature"]), (9, 0))
        self.assertNotIn("num_ctx", body)
        self.assertEqual(body["chat_template_kwargs"], {"enable_thinking": True})
        self.assertEqual(body["response_format"]["json_schema"]["schema"], {"type": "object"})

    def test_tool_results_find_their_calls(self):
        call = lambda name: {"function": {"name": name, "arguments": {"q": "ж"}}}
        body = to_openai("chat", {"model": MODEL, "options": {"num_predict": 1}, "messages": [
            {"role": "assistant", "content": "", "tool_calls": [call("a"), call("b"), call("a")]},
            {"role": "tool", "content": "2", "tool_name": "b"},
            {"role": "tool", "content": "1", "tool_name": "a"},
            {"role": "tool", "content": "3"}]})
        calls, *results = body["messages"]
        ids = [item["id"] for item in calls["tool_calls"]]
        self.assertEqual([item["tool_call_id"] for item in results], [ids[1], ids[0], ids[2]])
        self.assertEqual(json.loads(calls["tool_calls"][0]["function"]["arguments"]), {"q": "ж"})
        with self.assertRaises(StrataError):
            to_openai("chat", {"model": MODEL, "options": {"num_predict": 1},
                               "messages": [{"role": "tool", "content": "?"}]})

    def test_answers_become_ollama_answers(self):
        chat = from_openai("chat", MODEL, answer("tool_calls", content=None, reasoning_content="hm", tool_calls=[
            {"id": "x", "type": "function", "function": {"name": "a", "arguments": '{"q":1}'}}]), 2)
        self.assertEqual(chat["message"], {"role": "assistant", "content": "", "thinking": "hm",
                                           "tool_calls": [{"function": {"name": "a", "arguments": {"q": 1}}}]})
        self.assertEqual((chat["done"], chat["done_reason"], chat["eval_count"]), (True, "stop", 3))
        text = from_openai("generate", MODEL, answer("length"), 2)
        self.assertEqual((text["response"], text["done_reason"]), ("hi", "length"))

    def test_incomplete_answers_are_rejected(self):
        for broken in ({}, {"choices": []}, answer(None), answer("error"),
                       answer(tool_calls=[{"function": {"name": "a", "arguments": "{"}}])):
            with self.subTest(broken=broken), self.assertRaises(StrataError):
                from_openai("chat", MODEL, broken, 1)


class ReleaseTests(unittest.TestCase):
    def test_voice_jobs_starting_together_ask_strata_once(self):
        server, state, errors = StrataHTTP("http://strata", "token"), {"loaded": True, "calls": 0}, []

        def call(path, body=None, timeout=10):
            if path == "/health":
                return {"loaded": state["loaded"]}
            state["calls"] += 1
            if state["calls"] > 1:
                raise StrataError("busy")
            time.sleep(0.1)
            state["loaded"] = False
            return {}

        def release():
            try:
                server.release()
            except StrataError as error:
                errors.append(error)
        server._call = call
        threads = [threading.Thread(target=release) for _ in range(3)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        self.assertEqual((errors, state["calls"]), ([], 1))


class QueueTests(unittest.TestCase):
    def setUp(self):
        test = self
        self.log, self.loaded, self.status, self.model = [], False, 200, SERVER_MODEL
        self.texts = []

        class Server(BaseHTTPRequestHandler):
            def reply(self, value, status=200):
                body = json.dumps(value).encode()
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                self.reply({"loaded": test.loaded, "model": test.model, "engine": "0.1.100",
                            "context": {"native": 65536}})

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                test.log.append(("strata", self.path, self.headers["Authorization"]))
                test.loaded = self.path != "/v1/unload"
                test.body = body
                text = test.texts.pop(0) if test.texts and self.path != "/v1/unload" else "hi"
                if text == "bad json":
                    self.reply({"error": {"code": "structured_output_failed",
                                          "message": "model did not return valid JSON: line 3"}}, 502)
                else:
                    self.reply(answer(content=text), test.status)

            def log_message(self, *_):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Server)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.ollama = FakeOllama(self.log, ["glm-ocr:latest"])
        self.broker = Broker(Path(temporary.name) / "db", self.ollama, FakeWol(self.log))
        self.addCleanup(self.broker.db.close)
        self.broker.strata = StrataHTTP(f"http://127.0.0.1:{server.server_port}", "secret")

    def ask(self):
        job = self.broker.submit("openclaw-strata-qwen4", "chat", {
            "model": MODEL, "messages": [{"role": "user", "content": "hello"}]}, source="openclaw")
        self.assertTrue(self.broker.dispatch_once())
        return self.broker.status(job["id"])

    def test_ollama_leaves_the_card_before_strata_and_the_other_way_round(self):
        job = self.ask()
        self.assertEqual((job["state"], job["result"]["message"]["content"]), ("completed", "hi"))
        self.assertEqual(self.body["max_tokens"], PROFILES["openclaw-strata-qwen4"].max_output)
        events = [item for item in self.log if item[0] in {"unload", "strata"}]
        self.assertEqual(events, [("unload", "glm-ocr:latest"),
                                  ("strata", "/v1/chat/completions", "Bearer secret")])
        self.assertTrue(self.loaded)
        self.broker.submit(TEXT, "chat", chat("x"))
        self.assertTrue(self.broker.dispatch_once())
        self.assertFalse(self.loaded)
        unload = self.log.index(("strata", "/v1/unload", "Bearer secret"))
        self.assertLess(unload, next(i for i, item in enumerate(self.log) if item[0] == "run"))

    def nextcloud(self, dispatched=True, **changes):
        self.addCleanup(PROFILES.__setitem__, QWEN64_PROFILE, PROFILES[QWEN64_PROFILE])
        take_nextcloud()
        path = Path(self.broker.database).with_name("sources.json")
        path.write_text(json.dumps({"version": 1, "sources": {"nextcloud": {
            "enabled": True, "admission_allowed": True, "weight": 1}}}), encoding="utf-8")
        self.broker.source_policy = SourcePolicy(path)
        job = self.broker.submit(QWEN64_PROFILE, "generate", {
            "prompt": "describe", "images": [PNG], "think": True, "stream": False,
            "options": dict(NEXTCLOUD_CONTRACT["options"]), **changes},
            source="nextcloud", source_item_id="1", external_id=str(len(self.log)))
        self.assertEqual(self.broker.dispatch_once(policy=self.broker.source_policy), dispatched)
        return self.broker.nextcloud_projection(self.broker.status(job["id"]))

    def test_nextcloud_answer_names_the_model_that_ran(self):
        self.texts = ["Стена."]
        job = self.nextcloud()
        self.assertEqual((job["state"], job["result"]["response"]), ("completed", "Стена."))
        self.assertEqual(self.body["messages"][0], {"role": "system", "content": NEXTCLOUD_CONTRACT["system"]})
        self.assertEqual(job["request_contract"], NEXTCLOUD_CONTRACT)
        proof = job["execution_evidence"]
        self.assertEqual((proof["server_model"], proof["engine"], proof["context_length"]),
                         (SERVER_MODEL, "0.1.100", 65536))
        self.assertEqual(self.body["chat_template_kwargs"], {"enable_thinking": True})
        with self.assertRaises(ValueError):
            self.nextcloud(options={"num_ctx": 1, "num_predict": 1, "temperature": 0})

    def test_backlog_waits_while_strata_is_down(self):
        server, self.broker.strata = self.broker.strata, StrataHTTP("http://127.0.0.1:9", "secret")
        self.assertEqual(self.nextcloud(dispatched=False)["state"], "queued")
        self.broker.strata, self.broker._strata_ready_after = server, 0
        self.assertTrue(self.broker.dispatch_once(policy=self.broker.source_policy))

    def test_backlog_pauses_after_a_failed_job(self):
        self.status = 503
        self.assertEqual(self.nextcloud()["state"], "failed")
        self.status = 200
        self.assertEqual(self.nextcloud(dispatched=False)["state"], "queued")

    def test_foreign_words_are_asked_about_once(self):
        asked = lambda: sum(item[:2] == ("strata", "/v1/chat/completions") for item in self.log)
        self.texts = ["Слева emergence стены, 推测ительно.", "Слева край стены.", "never used"]
        self.assertEqual(self.nextcloud()["result"]["response"], "Слева край стены.")
        self.assertIn("emergence, 推测", self.body["messages"][0]["content"])
        self.assertEqual(asked(), 2)

    def test_a_worse_second_answer_is_dropped(self):
        self.texts = ["Слева tilt.", "Слева tilt и chair."]
        self.assertEqual(self.nextcloud()["result"]["response"], "Слева tilt.")

    def test_quotes_keys_and_prompt_words_are_not_foreign(self):
        text = '{"summary_ru": "Надпись «sale», HP 250g, кадр pts."}'
        self.assertEqual(stray_words(text, "index/pts"), [])

    def test_a_malformed_window_is_asked_about_once(self):
        prompt = 'Опиши.\nFRAME_MANIFEST: [{"frame_index": 3, "pts": 0.1, "sha256": "a"}]'
        window = lambda **changes: json.dumps({"summary_ru": "Стена.", "limitations": ["Нет звука."], "frames": [
            {"index": 3, "pts": 0.1, "description_ru": "Стена."}], **changes}, ensure_ascii=False)
        self.assertEqual(window_faults(window(), prompt), [])
        self.assertEqual(window_faults("не JSON", "Опиши фото."), [])
        for bad in ("не JSON", "[]", window(frames=[]), window(extra=1), window(limitations=[1]),
                    window(frames=[{"index": 3, "pts": 0.2}])):
            self.assertTrue(window_faults(bad, prompt), bad)
        request = {"model": MODEL, "prompt": prompt, "options": {}}
        answers = [window(limitations="Нет звука."), window()]
        asked = []
        def run(kind, sent, timeout):
            asked.append(sent["system"])
            return {"response": answers[len(asked) - 1], "done_reason": "stop"}
        self.broker.strata.run = run
        self.assertEqual(self.broker.strata.describe(request, 600)["response"], window())
        self.assertEqual(len(asked), 2)
        self.assertIn("limitations — список строк", asked[1])

    def test_nextcloud_rejects_an_answer_from_another_model(self):
        self.model = "something-else"
        self.assertEqual(self.nextcloud()["state"], "failed")

    def test_server_error_fails_the_job(self):
        self.status = 503
        job = self.ask()
        self.assertEqual(job["state"], "failed")
        self.assertIn("HTTP 503", job["error"])

    def test_olya_and_syncopia_contracts_run_on_strata(self):
        schema = {"type": "object"}
        text = [{"role": "system", "content": "s"}, {"role": "user", "content": "u"}]
        for source, profile, kind, payload, think in (
                ("olya-vision", "olya-vision-qwen4", "generate",
                 {"prompt": "p", "images": [PNG], "format": schema}, True),
                ("olya-decision", "olya-decision-qwen4", "generate", {"prompt": "p", "format": schema}, True),
                ("syncopia-telegram-memory", "syncopia-memory-qwen4", "chat",
                 {"messages": text, "format": schema}, False)):
            with self.subTest(profile=profile):
                self.texts = ["{}"]
                # Clients name the model in the payload, as with the old profiles.
                job = self.broker.submit(profile, kind, {"model": MODEL, **payload}, source=source,
                                         external_id=profile, source_item_id="1")
                self.assertTrue(self.broker.dispatch_once())
                job = self.broker.status(job["id"])
                self.assertEqual((job["state"], job["result"]["model"]), ("completed", MODEL), job["error"])
                self.assertEqual(self.body["response_format"]["json_schema"]["schema"], schema)
                self.assertEqual(self.body["chat_template_kwargs"]["enable_thinking"], think)
                with self.assertRaises(ValueError):
                    self.broker.submit(profile, kind, {"model": MODEL, **payload}, source="openclaw")

    def test_bad_json_is_asked_about_once(self):
        self.texts = ["bad json", "{}"]
        self.assertEqual(self.ask()["result"]["message"]["content"], "{}")
        self.assertIn("line 3", self.body["messages"][0]["content"])
        self.assertEqual(self.body["messages"][1]["content"], "hello")
        self.texts = ["bad json", "bad json", "{}"]
        job = self.ask()
        self.assertEqual(job["state"], "failed")
        self.assertIn("valid JSON", job["error"])

    def test_an_absent_server_does_not_block_other_work(self):
        self.broker.strata = StrataHTTP("http://127.0.0.1:9", "secret")
        job = self.broker.submit(TEXT, "chat", chat("x"))
        self.assertTrue(self.broker.dispatch_once())
        self.assertEqual(self.broker.status(job["id"])["state"], "completed")
        self.assertEqual(self.ask()["state"], "failed")

    def test_pausing_the_queue_frees_the_card(self):
        self.ask()
        self.broker.set_queue_paused(True)
        self.broker.dispatch_once()
        self.assertFalse(self.loaded)


if __name__ == "__main__":
    unittest.main()
