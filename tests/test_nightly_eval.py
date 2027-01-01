"""Synthetic contracts only: no model calls, WOL, remote policy or real chats."""
import copy
import hashlib
import json
import tempfile
import unittest
from dataclasses import asdict
from pathlib import Path
from unittest.mock import patch

from broker import nightly_eval as lane
from broker.profiles import PROFILES, NIGHTLY_PROFILE_NAMES, VOICE_PROFILE_NAMES
from broker.service import Broker, SourcePolicy, SourceAdmissionBlocked

BOOL = dict(values=[False, True], default=True)
P = 'telegram-nightly-qwen38-v1'
SECRET = 'SYNTHETIC_RAW_THINKING_DO_NOT_PERSIST'


class FakeWol:
    def wake(self):
        pass


class NativeFake:
    def __init__(self):
        self.model = PROFILES[P].model
        self.metadata = copy.deepcopy(BOOL)
        self.requests = []
        self.context = 32768
        self.reason = 'stop'
        self.final = 'Final synthetic answer'
        self.bad_digest = False
        self.error = None

    def tags(self, **kwargs):
        return dict(models=[dict(name=k, digest=v if not self.bad_digest else '0'*64)
                            for k, v in lane.MODEL_DIGESTS.items()])

    def show(self, model, **kwargs):
        self.model = model
        return dict(thinking=copy.deepcopy(self.metadata))

    def ps(self, **kwargs):
        return dict(models=[dict(name=self.model, digest=lane.MODEL_DIGESTS[self.model],
                                context_length=self.context, size_vram=123)])

    def ensure_model_ready(self, model, **kwargs):
        self.model = model
        return True

    def run(self, kind, request):
        self.requests.append((kind, copy.deepcopy(request)))
        if self.error:
            raise RuntimeError(SECRET)
        return dict(model=request['model'], done=True, done_reason=self.reason,
                    message=dict(role='assistant', content=self.final, thinking=SECRET, reasoning=SECRET),
                    thinking=SECRET, ignored=dict(reasoning=SECRET),
                    total_duration=1_000_000_000, load_duration=200_000_000,
                    prompt_eval_count=1234, prompt_eval_duration=300_000_000,
                    eval_count=100, eval_duration=500_000_000,
                    final_tokens={'malformed': SECRET})


class NightlyTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.policy_path = self.root/'policy.json'
        self.policy_path.write_text(json.dumps(dict(sources={
            lane.SOURCE: dict(enabled=True, admission_allowed=True, weight=1),
            'pilot-mainpc': dict(enabled=True, admission_allowed=True, weight=1),
            'nextcloud': dict(enabled=True, admission_allowed=True, weight=7),
            'syncopia-telegram-memory': dict(enabled=True, admission_allowed=True, weight=4)})))
        self.policy = SourcePolicy(self.policy_path)
        self.gpu = NativeFake()
        self.broker = Broker(self.root/'broker.sqlite3', self.gpu, FakeWol(), source_policy=self.policy)
        self.addCleanup(self.broker.db.close)

    def payload(self, **changes):
        return dict(messages=[dict(role='user', content='Synthetic contract test, not an Astra case')],
                    think=False, native_thinking=copy.deepcopy(BOOL), options=dict(lane.OPTIONS), **changes)

    def submit(self, key='one', profile=P, payload=None, **changes):
        return self.broker.submit(**(dict(profile=profile, kind='chat', source=lane.SOURCE,
            source_item_id='synthetic', external_id=key, payload=self.payload() if payload is None else payload) | changes))

    def run_job(self):
        self.assertTrue(self.broker.dispatch_once(frozenset({lane.SOURCE}), self.policy))


    def test_all_four_profiles_dispatch_exact_limits_without_persisting_reasoning(self):
        before = self.policy_path.read_bytes()
        for profile in sorted(NIGHTLY_PROFILE_NAMES):
            job = self.submit(profile, profile=profile)
            self.assertNotIn('payload', job)
            self.run_job()
            result = self.broker.status(job['id'])
            req = self.gpu.requests[-1][1]
            self.assertEqual((req['model'], req['options'], req['think']),
                             (PROFILES[profile].model, lane.OPTIONS, False))
            self.assertNotIn('native_thinking', req)
            self.assertEqual((req['stream'], req['truncate'], req['shift']), (False, False, False))
            self.assertEqual((req['_broker_timeout_seconds'], req['keep_alive']), (1800, '300s'))
            self.assertEqual(result['execution_evidence']['runtime_context_length'], 32768)
            self.assertIsNone(result['execution_evidence']['effective_output_limit'])
            self.assertEqual(result['result']['eval_count'], 100)
            self.assertIsNone(result['result']['final_tokens'])
            self.assertTrue(result['result']['acceptable'])
            self.assertNotIn(SECRET, json.dumps(result))
        self.assertNotIn(SECRET, '\n'.join(self.broker.db.iterdump()))
        self.assertEqual(before, self.policy_path.read_bytes())

    def test_all_31_preexisting_profiles_are_unchanged(self):
        # Additive daily capacity is not one of the immutable original 31 profiles.
        # The two OCR lanes added for the current MAIN-PC catalogue are likewise
        # additive and are excluded here so this stays a freeze on the 31
        # pre-existing profiles rather than a moving target.
        from broker.syncopia_daily import PROFILE as DAILY_PROFILE
        from broker.profiles import OPENCLAW_LEGACY_PROFILE_NAMES
        added_fields = {'default_context', 'executor', 'occupancy_class', 'occupancy_cohort',
                        'occupancy_max_jobs', 'occupancy_peak_vram_bytes', 'occupancy_evidence'}
        from broker.syncopia_summary import MODELS as SUMMARY_MODELS
        # Dedicated summaries are additive; retain the original catalogue hash.
        added_profiles = {'openclaw-deepseek-ocr', 'openclaw-glm-ocr', 'openclaw-qwen4',
                          'openclaw-qwen4-longprobe-v1', 'openclaw-strata-qwen4', 'olya-vision-qwen4',
                          'olya-decision-qwen4', 'syncopia-memory-qwen4',
                          'inkling-llamacpp-v1',
                          'openclaw-inkling-llamacpp-v1'} | set(SUMMARY_MODELS)
        old = {k: {field: value for field, value in asdict(v).items() if field not in added_fields}
               for k, v in PROFILES.items()
               if k not in NIGHTLY_PROFILE_NAMES and k != DAILY_PROFILE and k not in VOICE_PROFILE_NAMES
               and k != "stt-whisper" and not k.startswith("uncensored-eval-")
               and k not in added_profiles}
        self.assertEqual(len(old), 31)
        from tests.profile_catalogue_baseline import original_catalogue
        # Check every authorized ceiling explicitly, then retain the original
        # immutable snapshot for all remaining fields; do not bless a new hash.
        old = original_catalogue(self, old)
        self.assertEqual(hashlib.sha256(json.dumps(old, sort_keys=True, separators=(',', ':')).encode()).hexdigest(),
                         'ddc9184d744685ed87969710c82a87cb53e7c7889780556b89b5e92824b611e2')
        # The added OCR lanes and the retained (deleted-artifact) lanes must all
        # remain distinct, real profiles with the same field shape.
        for name in sorted(added_profiles | OPENCLAW_LEGACY_PROFILE_NAMES):
            with self.subTest(profile=name):
                self.assertIn(name, PROFILES)
                self.assertTrue(PROFILES[name].model)
                self.assertIsNone(PROFILES[name].occupancy_cohort)
        self.assertEqual({p.model for k, p in PROFILES.items() if k in NIGHTLY_PROFILE_NAMES}, set(lane.MODEL_DIGESTS))
        for p in (PROFILES[k] for k in NIGHTLY_PROFILE_NAMES):
            self.assertEqual((p.max_context, p.max_output, p.max_images, p.max_schema_bytes, p.request_timeout_seconds),
                             (32768, 8192, 0, 0, 1800))

    def test_source_isolation_and_rejections_before_persistence(self):
        for profile in NIGHTLY_PROFILE_NAMES:
            for changes in (dict(source='pilot-mainpc'), dict(source='openclaw'), dict(source='nextcloud'),
                            dict(source='syncopia-telegram-memory'), dict(source=None),
                            dict(kind='generate'), dict(producer_storage={}), dict(external_id=None),
                            dict(source_item_id=None)):
                with self.subTest(profile=profile, changes=changes), self.assertRaises(ValueError):
                    self.submit(profile=profile, **changes)
        for profile in set(PROFILES) - NIGHTLY_PROFILE_NAMES:
            with self.assertRaises(ValueError):
                self.submit(profile=profile)
        for changes in (dict(images=[]), dict(format='json'), dict(tools=[]), dict(keep_alive=0),
                        dict(model='uninstalled'), dict(think=0), dict(think=None), dict(stream=True),
                        dict(truncate=True), dict(shift=True), dict(options=dict(lane.OPTIONS, num_ctx=999999)),
                        dict(options=dict(lane.OPTIONS, num_predict=8192.0)),
                        dict(messages=[dict(role='assistant', content='history')]),
                        dict(messages=[dict(role='user', content='x', thinking=SECRET)])):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.submit(payload=self.payload() | changes)
        self.assertEqual(self.broker.db.execute('SELECT count(*) FROM jobs').fetchone()[0], 0)

    def test_source_requires_explicit_registered_policy_and_replay_before_gates(self):
        job = self.submit()
        self.policy.set_admission_allowed(lane.SOURCE, False)
        self.assertEqual(self.submit()['id'], job['id'])
        with self.assertRaises(SourceAdmissionBlocked):
            self.submit('new')
        self.broker.source_policy = None
        with self.assertRaises(SourceAdmissionBlocked):
            self.submit('absent-policy')

    def test_idempotent_hash_item_profile_checks_restart_and_no_retries(self):
        job = self.submit()
        for changes in (dict(source_item_id='changed'), dict(profile='telegram-nightly-gemma12-v1'),
                        dict(payload=self.payload() | dict(think=True)),
                        dict(payload=self.payload() | dict(messages=[dict(role='user', content='changed')]))):
            with self.assertRaises(ValueError):
                self.submit(**changes)
        other = Broker(self.root/'broker.sqlite3', self.gpu, FakeWol(), source_policy=self.policy)
        try:
            self.assertEqual(other.submit(P, 'chat', self.payload(), lane.SOURCE, 'synthetic', 'one')['id'], job['id'])
        finally:
            other.db.close()
        self.broker.cancel(job['id'])
        with self.assertRaisesRegex(ValueError, 'never retries'):
            self.broker.retry(job['id'])
        with self.assertRaisesRegex(ValueError, 'never retries'):
            self.broker.bulk_retry_failed(lane.SOURCE)

    def test_backlog_admission_has_no_job_count_cap(self):
        # Broker admission no longer enforces the campaign's 32-lifetime-cell /
        # one-outstanding contract; any backlog accumulates and is scheduled.
        for i in range(40):
            job = self.submit(str(i))
        self.assertEqual(self.broker.db.execute(
            "SELECT count(*) FROM jobs WHERE source=? AND state='queued'",
            (lane.SOURCE,)).fetchone()[0], 40)
        # Exact keyed replay works with no cap gate in front of it.
        self.assertEqual(self.submit('31')['id'], self.broker.db.execute(
            "SELECT id FROM jobs WHERE external_id='31'").fetchone()[0])
        # The runner helper journal keeps the bounded 32-cell campaign contract.
        self.assertEqual(lane.MAX_CALLS, 32)
        self.run_job()  # one job dispatches; 39 remain queued
        self.assertEqual(self.broker.db.execute(
            "SELECT count(*) FROM jobs WHERE source=? AND state='queued'",
            (lane.SOURCE,)).fetchone()[0], 39)
        # Tombstones still never recreate a key.
        with self.broker.db:
            self.broker.db.execute("INSERT INTO job_retention_tombstones(job_id,source,external_id,profile,kind,final_state,input_hash,created,purged_at) SELECT id,source,external_id,profile,kind,state,input_hash,created,0 FROM jobs WHERE external_id='0'")
            self.broker.db.execute("DELETE FROM jobs WHERE external_id='0'")
        with self.assertRaisesRegex(ValueError, 'retention expired'):
            self.submit('0')

    def test_native_always_thinking_levels_are_not_off_and_drift_fails_before_inference(self):
        self.gpu.metadata = dict(values=['low', 'high'], default='high')
        with self.assertRaisesRegex(ValueError, 'unsupported'):
            self.submit(payload=self.payload() | dict(native_thinking=self.gpu.metadata))
        payload = self.payload() | dict(native_thinking=self.gpu.metadata, think='low')
        job = self.submit(payload=payload)
        self.run_job()
        self.assertEqual(self.gpu.requests[-1][1]['think'], 'low')
        self.assertEqual(self.broker.status(job['id'])['execution_evidence']['native_thinking']['values'], ['low', 'high'])
        drift = self.submit('drift', payload=payload)
        self.gpu.metadata = dict(values=['low', 'medium', 'high'], default='high')
        self.run_job()
        self.assertEqual(len(self.gpu.requests), 1)
        self.assertEqual(self.broker.status(drift['id'])['state'], 'failed')
        self.assertEqual(self.broker.status(job['id'])['state'], 'completed')

    def test_native_missing_metadata_wrong_artifact_and_clamped_context_fail_closed(self):
        for mode in ('metadata', 'digest', 'context', 'error'):
            self.gpu = NativeFake()
            self.broker.ollama = self.gpu
            if mode == 'metadata':
                self.gpu.metadata = None
            if mode == 'digest':
                self.gpu.bad_digest = True
            if mode == 'context':
                self.gpu.context = 16384
            if mode == 'error':
                self.gpu.error = True
            job = self.submit(mode)
            self.run_job()
            self.assertEqual(self.broker.status(job['id'])['state'], 'failed')
            self.assertNotIn(SECRET, '\n'.join(self.broker.db.iterdump()))
            self.assertEqual(len(self.gpu.requests), 1 if mode in ('context', 'error') else 0)

    def test_length_empty_unknown_and_inline_thinking_rejected_for_quality(self):
        for reason, final, state in (('length', 'partial', 'completed'), ('stop', '', 'completed'),
                                     ('unknown', 'text', 'completed'), ('stop', '<think>RAW</think>answer', 'failed')):
            self.gpu.reason, self.gpu.final = reason, final
            job = self.submit(reason+str(len(self.gpu.requests)))
            self.run_job()
            result = self.broker.status(job['id'])
            self.assertEqual(result['state'], state)
            if state == 'completed':
                self.assertFalse(result['result']['acceptable'])
                self.assertEqual(result['result']['truncated'], reason == 'length')
            self.assertNotIn('<think>', '\n'.join(self.broker.db.iterdump()))


    def test_text_only_literal_urls_stay_text_without_network(self):
        url_text = 'Literal only https://example.invalid/document.pdf image.jpg audio.ogg'
        with patch('socket.socket') as network:
            normalized = lane.normalize_request(self.payload() | dict(messages=[dict(role='user', content=url_text)]), P)
            network.assert_not_called()
        self.assertEqual(normalized['messages'][0]['content'], url_text)
        for message in (dict(role='user', content=[dict(type='image_url', image_url='x')]),
                        dict(role='user', content='caption', images=['x']),
                        dict(role='user', content='caption', audio='x')):
            with self.assertRaises(ValueError):
                lane.normalize_request(self.payload() | dict(messages=[message]), P)


if __name__ == '__main__':
    unittest.main()
