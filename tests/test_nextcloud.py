"""The Nextcloud photo lane: admission, projection and the Ollama run behind it."""
import base64
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

from broker import residency
from broker.compat import NEXTCLOUD_SOURCES, validate_nextcloud_payload
from broker.http import serve
from broker.qwen_budget import CONTRACT, PROFILE, project
from broker.service import Broker, SourceAdmissionBlocked, SourcePolicy, SourceQueueFull
from support import TEXT, resident

QUERY = '?projection=nextcloud-final-v1'
FAMILY = 'Nextcloud requires its dedicated source/profile and generate'


class FakeGPU:
    def __init__(self):
        self.requests = []
        self.resident = resident(CONTRACT['model'])
        self.result = {'response': 'synthetic description', 'done': True, 'done_reason': 'stop',
                       'eval_count': 12, 'thinking': 'PRIVATE'}

    def ps(self, **_):
        return {'models': [json.loads(json.dumps(self.resident))]}

    def is_ready(self, model):
        return model == CONTRACT['model']

    def run(self, kind, request):
        self.requests.append((kind, request))
        return {'model': request['model'], **self.result}


class FakeWOL:
    def wake(self):
        pass


class NextcloudTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.policy_path = self.root / 'policy.json'
        self.write_policy(**{'nextcloud': {'weight': 7, 'enabled': True, 'admission_allowed': True},
                             'nextcloud-alt10': {'weight': 1}, 'openclaw': {'weight': 1},
                             'local-voice': {'weight': 2}})
        self.policy = SourcePolicy(self.policy_path)
        self.gpu = FakeGPU()
        self.broker = self.open()
        self.payload = {'prompt': 'describe', 'think': True,
                        'images': [base64.b64encode(b'fixture').decode()]}

    def write_policy(self, **sources):
        self.policy_path.write_text(json.dumps({'sources': sources}))

    def open(self):
        broker = Broker(self.root / 'test.sqlite3', self.gpu, FakeWOL(), source_policy=self.policy)
        self.addCleanup(broker.db.close)
        return broker

    def submit(self, key='version1', payload=None, **changes):
        return self.broker.submit(**{
            'profile': PROFILE, 'kind': 'generate', 'source': 'nextcloud', 'external_id': key,
            'source_item_id': '3', 'payload': payload or self.payload, **changes})

    def run_next(self, job):
        self.assertTrue(self.broker.dispatch_once(policy=self.policy))
        return self.broker.status(job['id'])

    def test_request_runs_with_server_owned_settings(self):
        job = self.submit()
        self.assertEqual(self.run_next(job)['state'], 'completed')
        kind, request = self.gpu.requests[0]
        self.assertEqual((kind, request['model']), ('generate', CONTRACT['model']))
        self.assertEqual(request['options'], CONTRACT['options'])
        self.assertIs(request['think'], True)
        self.assertEqual(request['_broker_timeout_seconds'], 1800)

    def test_same_key_returns_the_same_job_in_every_state(self):
        job = self.submit()
        self.assertEqual(self.submit()['id'], job['id'])
        with self.assertRaisesRegex(ValueError, 'item conflict'):
            self.submit(source_item_id='other')
        self.assertEqual(self.run_next(job)['payload'], {})
        self.assertEqual(self.submit()['id'], job['id'])
        with self.assertRaisesRegex(ValueError, 'another request'):
            self.submit(payload=self.payload | {'prompt': 'changed'})
        self.policy.set_admission_allowed('nextcloud', False)
        self.assertEqual(self.submit()['id'], job['id'])
        with self.assertRaises(SourceAdmissionBlocked):
            self.submit('version2')
        self.assertEqual(len(self.gpu.requests), 1)

    def test_concurrent_same_key_and_restart_keep_one_job(self):
        jobs = []
        threads = [threading.Thread(target=lambda: jobs.append(self.submit()['id']))
                   for _ in range(8)]
        for thread in threads: thread.start()
        for thread in threads: thread.join()
        self.assertEqual((len(jobs), len(set(jobs))), (8, 1))
        replay = self.open().submit(PROFILE, 'generate', self.payload, 'nextcloud', '3', 'version1')
        self.assertEqual(replay['id'], jobs[0])

    def test_source_profile_and_kind_belong_together(self):
        self.assertEqual(NEXTCLOUD_SOURCES, {'nextcloud', 'nextcloud-alt10'})
        for source in NEXTCLOUD_SOURCES:
            self.assertEqual(self.submit(source=source)['payload'],
                             validate_nextcloud_payload(self.payload))
            for changes in ({'profile': TEXT}, {'kind': 'chat'}):
                with self.subTest(source=source, changes=changes), \
                        self.assertRaisesRegex(ValueError, FAMILY):
                    self.submit('bad', source=source, **changes)
            for missing in ('external_id', 'source_item_id'):
                with self.subTest(source=source, missing=missing), \
                        self.assertRaisesRegex(ValueError, 'external_id and source_item_id'):
                    self.submit(source=source, **{missing: None})
        for source in ('openclaw', 'olya-vision', None):
            with self.subTest(source=source), self.assertRaisesRegex(ValueError, FAMILY):
                self.submit('bad', source=source)

    def test_payload_is_checked(self):
        options = CONTRACT['options']
        for changes in (
                {'model': 'other'}, {'images': ['!!']}, {'images': ['']},
                {'images': self.payload['images'] * 5}, {'prompt': 'x' * 16385},
                {'think': False}, {'think': 1}, {'think': None}, {'think': 'max'},
                {'options': {'num_ctx': 999999}}, {'options': options | {'num_predict': 32768}},
                {'options': options | {'num_ctx': 65536.0}},
                {'options': options | {'temperature': False}},
                {'tools': []}, {'messages': []}, {'stream': True}, {'keep_alive': -1}):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.submit(payload=self.payload | changes)
        with self.assertRaises(ValueError):
            self.submit(payload={k: v for k, v in self.payload.items() if k != 'think'})
        # The normalized form is accepted as is.
        self.submit(payload=validate_nextcloud_payload(self.payload))

    def test_backlog_is_limited_by_bytes_not_by_count(self):
        first = self.submit()
        for number in range(299):
            self.submit(f'bulk-{number}')
        self.assertEqual(self.broker.health()['queue_depth'], 300)
        self.broker.db.execute('UPDATE jobs SET input_bytes=? WHERE id=?', (256 * 1024**2, first['id']))
        self.broker.db.commit()
        with self.assertRaises(SourceQueueFull):
            self.submit('over-bytes')
        self.assertEqual(self.submit()['id'], first['id'])

    def test_missing_policy_blocks_admission(self):
        self.broker.use_source_policy(None)
        with self.assertRaises(SourceAdmissionBlocked):
            self.submit()
        self.write_policy(openclaw={'weight': 1})
        self.broker.use_source_policy(SourcePolicy(self.policy_path))
        self.assertEqual(self.submit()['state'], 'queued')

    def test_wrong_model_or_small_context_fails_the_job(self):
        right = self.gpu.resident
        for changes, runs in (({'digest': '0' * 64}, 0),
                              ({'details': {'quantization_level': 'Q8'}}, 0),
                              ({'context_length': 16384}, 1)):
            with self.subTest(changes=changes):
                self.gpu.requests.clear()
                self.gpu.resident = right | changes
                self.assertEqual(self.run_next(self.submit(str(changes)))['state'], 'failed')
                self.assertEqual(len(self.gpu.requests), runs)

    def test_waiting_voice_shortens_keep_alive_and_the_receipt_says_so(self):
        job = self.submit()
        self.broker.submit(
            'voice-whisper-gpu-large-v3-v1', 'transcribe',
            {'filename': 'audio.ogg', 'audio_base64': base64.b64encode(b'synthetic').decode()},
            source='local-voice')
        self.broker._execute(self.broker.db.execute('SELECT * FROM jobs WHERE id=?', (job['id'],)).fetchone())
        self.assertEqual(self.gpu.requests[-1][1]['keep_alive'], '30s')
        with patch.object(residency, 'VOICE_DEMAND_KEEP_ALIVE_SECONDS', 10):
            projected = self.broker.nextcloud_projection(self.broker.status(job['id']))
        self.assertEqual(projected['execution_keep_alive']['actual_seconds'], 30)

    def test_projection_hides_reasoning_and_keeps_evidence(self):
        job = self.submit()
        queued = self.broker.nextcloud_projection(job)
        self.assertEqual(queued['request_contract'], CONTRACT)
        self.assertRegex(queued['input_hash'], r'^sha256:[a-f0-9]{64}$')
        final = self.run_next(job)
        projected = self.broker.nextcloud_projection(final)
        self.assertEqual(projected['result']['response'], 'synthetic description')
        self.assertEqual(projected['execution_evidence']['after']['context_length'], 65536)
        self.assertNotIn('PRIVATE', json.dumps(projected))
        self.assertNotIn('payload', projected)
        raw = final['result']['_broker_execution_evidence']
        raw['after']['details']['thinking'] = 'PRIVATE'
        self.assertNotIn('PRIVATE', json.dumps(project(raw)))
        for change in ({'sampled_at': float('nan')}, {'model_digest': 'sha256:' + '0' * 64},
                       {'options': CONTRACT['options'] | {'num_ctx': 16384}}):
            self.assertIsNone(project(raw | change))

    def test_projection_never_touches_private_fields(self):
        class Guard(dict):
            def get(self, key, *args):
                if key in ('thinking', 'analysis', 'reasoning'):
                    raise AssertionError('private field accessed')
                return super().get(key, *args)
            def items(self): raise AssertionError('raw result enumerated')
            def __iter__(self): raise AssertionError('raw result iterated')
        job = self.submit()
        job['result'] = Guard(model={'thinking': 'PRIVATE'}, response={'thinking': 'PRIVATE'},
                              done=True, eval_count=True, error='PRIVATE')
        projected = self.broker.nextcloud_projection(job)
        self.assertNotIn('PRIVATE', json.dumps(projected))
        self.assertIsNone(projected['result']['response'])
        self.assertIsNone(projected['result']['eval_count'])
        self.assertTrue(projected['result']['error'])
        with self.assertRaises(ValueError):
            self.broker.nextcloud_projection(job | {'source': 'openclaw'})
        self.assertIsNone(self.broker.nextcloud_projection(None))

    def test_http(self):
        server = serve(self.broker, port=0, policy=self.policy)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        opener = build_opener(ProxyHandler({}))

        def request(path, body=None):
            call = Request(f'http://127.0.0.1:{server.server_port}{path}',
                           data=None if body is None else json.dumps(body).encode(),
                           headers={'Content-Type': 'application/json'})
            try:
                with opener.open(call, timeout=5) as response:
                    return response.status, json.load(response)
            except HTTPError as error:
                return error.code, json.load(error)

        try:
            body = {'source': 'nextcloud', 'profile': PROFILE, 'kind': 'generate',
                    'source_item_id': '3', 'external_id': 'wire', 'payload': self.payload}
            for query in ('?projection=wrong', '?projection=', QUERY + '&projection=nextcloud-final-v1'):
                self.assertEqual(request('/v1/jobs' + query, body)[0], 400)
            self.assertEqual(request('/v1/jobs' + QUERY, [])[0], 400)
            for source in ('other', None, ''):
                self.assertEqual(request('/v1/jobs' + QUERY, body | {'source': source}),
                                 (400, {'error': 'unsupported projection'}))
            self.assertEqual(self.broker.health()['queue_depth'], 0)
            status, job = request('/v1/jobs' + QUERY, body)
            self.assertEqual((status, job['projection']), (202, 'nextcloud-final-v1'))
            self.assertNotIn('payload', job)
            path = '/v1/jobs/' + job['id']
            self.assertEqual(request(path + QUERY)[1]['state'], 'queued')
            self.assertIn('payload', request(path)[1])
            found = request('/v1/correlations?source=nextcloud&external_id=wire')[1]['jobs']
            self.assertEqual(found[0]['job_id'], job['id'])
            self.broker.dispatch_once(policy=self.policy)
            final = request(path + QUERY)[1]
            self.assertEqual((final['state'], final['result']['response']),
                             ('completed', 'synthetic description'))
            self.assertNotIn('PRIVATE', json.dumps(final))
            self.assertEqual(request(path)[1]['result']['model'], CONTRACT['model'])
            self.assertEqual(request('/v1/jobs' + QUERY, body)[1]['id'], job['id'])
            self.assertEqual(request(path + '?projection=wrong')[0], 400)
            self.assertEqual(request('/v1/jobs/' + '0' * 8 + QUERY)[0], 404)
            alt = request('/v1/jobs' + QUERY, body | {'source': 'nextcloud-alt10'})
            self.assertEqual((alt[0], alt[1]['source']), (202, 'nextcloud-alt10'))
            self.assertEqual(request('/v1/jobs/' + alt[1]['id'] + QUERY)[0], 200)
        finally:
            server.shutdown(); thread.join(); server.server_close()


if __name__ == '__main__':
    unittest.main()
