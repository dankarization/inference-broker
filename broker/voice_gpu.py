"""Request-owned Windows voice custody under the existing broker queue lease.

Never unload Ollama: a resident model may still belong to an out-of-band caller.
A tracked worker request owns a durable existing GPU fence until release proof.
"""
from contextlib import contextmanager
from contextvars import ContextVar
import json
import logging
import time
import urllib.request
import uuid

PREFIX = 'voice|'
CURRENT = ContextVar('queued_voice_gpu', default=None)
LOGGER = logging.getLogger('ollama_inference_broker.audit')


def parse_fence(fence):
    value = fence.get('request_id', '') if fence else ''
    if not isinstance(value,str) or not value.startswith(PREFIX):return None
    try:
        _, profile, request_id = value.split('|')
        if str(uuid.UUID(request_id)) != request_id:return None
        from .voice import _HTTP_WORKERS
        if profile not in _HTTP_WORKERS:return None
        return profile, request_id
    except (ValueError,TypeError):return None


def worker(profile, path, *, request_id=None, release=False):
    from .voice import _HTTP_WORKERS
    import os
    prefix, _, model = _HTTP_WORKERS[profile]
    url=os.environ.get('BROKER_'+prefix+'_URL','').rstrip('/')
    token=os.environ.get('BROKER_'+prefix+'_TOKEN','')
    if not url or not token:raise RuntimeError('voice worker custody unconfigured')
    headers={'Authorization':'Bearer '+token}
    if request_id:headers['X-Request-Id']=request_id
    req=urllib.request.Request(url+path,headers=headers,method='POST' if release else 'GET',
        data=b'' if release else None)
    from .voice import open_worker
    with open_worker(profile, req, 5) as response:
        raw=response.read(65537)
        if len(raw)>65536:raise RuntimeError('voice custody response exceeds bound')
        result=json.loads(raw)
    if not isinstance(result,dict):raise RuntimeError('voice custody response invalid')
    return result


def status(profile):
    from .voice import _HTTP_WORKERS
    result=worker(profile,'/v1/status')
    if (result.get('model')!=_HTTP_WORKERS[profile][2]
            or result.get('request_owned_release') is not True
            or type(result.get('request_tracking')) is not bool
            or type(result.get('active_jobs')) is not int
            or result.get('active_jobs')<0
            or type(result.get('model_loaded')) is not bool):
        raise RuntimeError('request-owned voice custody capability unavailable')
    return result


# Video memory one job may take, MiB: what the worker asks for before loading.
MEMORY_MIB = {
    'voice-gigaam-v1': 900,
    'voice-whisper-gpu-v1': 1500,
    'voice-whisper-gpu-large-v3-v1': 2760,
    'voice-diarization-v1': 1700,  # measured peak 1337
}


def shared(broker):
    """Voice jobs share the card with each other, so finished models stay loaded."""
    return getattr(broker,'gpu_memory',None) is not None


def finished(observed, request_id):
    return observed['active_jobs']==0 and observed.get('last_request_id')==request_id


def release_idle(broker, only_if_full=False):
    """Unload idle voice models: all of them, or until running jobs fit."""
    memory=broker.gpu_memory
    idle=[]
    for profile in MEMORY_MIB:
        if profile in memory.used:continue
        try:
            observed=status(profile)
            if observed['model_loaded'] and observed['active_jobs']==0 and observed.get('last_request_id'):
                idle.append((profile,observed['last_request_id']))
        except Exception:continue  # no answer: the worker checks free memory itself
    free=memory.total-sum(memory.used.values())-sum(MEMORY_MIB[p] for p,_ in idle)
    for profile,last in idle:
        if only_if_full and free>=0:break
        try:worker(profile,'/v1/release',request_id=last,release=True)
        except Exception as error:
            LOGGER.warning('voice model release failed (%s)',type(error).__name__)
            continue
        free+=MEMORY_MIB[profile]


def reconcile(broker, fence):
    parsed=parse_fence(fence)
    if not parsed:return False
    profile, request_id=parsed
    try:
        observed=status(profile)
        if not finished(observed,request_id):return False
        if shared(broker):
            broker.clear_executor_fence(fence['request_id'])
            return True
        if (observed['model_loaded'] or observed.get('gpu_release_confirmed') is not True
                or observed.get('last_request_gpu_released') is not True):
            # Worker must check X-Request-Id under its own admission lock.
            released=worker(profile,'/v1/release',request_id=request_id,release=True)
            if released.get('gpu_released') is not True:return False
            observed=status(profile)
        if (observed['active_jobs']==0 and observed['model_loaded'] is False
                and observed.get('last_request_id')==request_id
                and observed.get('gpu_release_confirmed') is True
                and observed.get('last_request_gpu_released') is True):
            broker.clear_executor_fence(fence['request_id'])
            return True
    except Exception:
        # Unknown transport/release is still owned; never turn it into a new
        # inference, completion claim or an unfenced LLM allocation.
        return False
    return False


@contextmanager
def queued(broker, row):
    guard=Guard(broker,row['id'])
    token=CURRENT.set(guard)
    started=time.perf_counter()
    outcome='failed'
    try:
        yield
        outcome='completed'
    finally:
        CURRENT.reset(token)
        # Diagnostics must never mask an executor result or its original error.
        try:
            LOGGER.info(json.dumps({
                'event':'voice.execution_timing', 'job_id':row['id'],
                'profile':row['profile'], 'outcome':outcome,
                'queue_wait_seconds':max(0.,row['started']-row['queued_at']),
                'execution_seconds':round(time.perf_counter()-started,6),
                'stages_seconds':{k:round(v,6) for k,v in guard.timings.items()},
                'worker_calls':guard.worker_calls,
                'fence_pending':any(f['job_id']==row['id'] for f in broker.executor_fences()),
            },sort_keys=True))
        except Exception:
            pass



class Claim:
    def __init__(self,request_id,deadline):
        self.request_id,self.deadline=request_id,deadline
        self.upload_started=False
        self.previous_id=None
    def remaining(self):
        value=self.deadline-time.monotonic()
        if value<=0:raise TimeoutError('queued voice GPU execution deadline')
        return value


class Guard:
    def __init__(self,broker,job_id):
        self.broker,self.job_id=broker,job_id
        self.timings={}
        self.worker_calls=0

    @contextmanager
    def span(self,name):
        started=time.perf_counter()
        try:yield
        finally:self.timings[name]=self.timings.get(name,0.)+time.perf_counter()-started

    def wait_for_ollama(self,deadline):
        # /api/ps cannot prove ownership. Never unload a resident model here.
        # A prior shorter request TTL is a hint, not a GPU release proof.
        while True:
            residents=self.broker.ollama.ps(timeout_seconds=5)
            if not isinstance(residents,dict) or not isinstance(residents.get('models'),list):
                raise RuntimeError('Ollama residency unknown')
            if not residents['models']:break
            remaining=deadline-time.monotonic()
            if remaining<=0:raise TimeoutError('Ollama residency did not naturally release before voice deadline')
            time.sleep(min(1,remaining))

    @contextmanager
    def claim(self,profile,timeout):
        deadline=time.monotonic()+timeout
        if not shared(self.broker):
            with self._claim(profile,deadline) as claim:yield claim
            return
        memory=self.broker.gpu_memory
        waiting=time.perf_counter()
        with memory.reserve(profile,MEMORY_MIB[profile],deadline):
            self.timings['gpu_wait']=time.perf_counter()-waiting
            memory.voice_loaded=True
            if self.broker.strata is not None:
                with self.span('strata_release'):self.broker.strata.release()
            release_idle(self.broker,only_if_full=True)
            with self._claim(profile,deadline) as claim:yield claim

    @contextmanager
    def _claim(self,profile,deadline):
        with self.span('ollama_residency_wait'):
            self.wait_for_ollama(deadline)
        with self.span('worker_preflight'):
            observed=status(profile)
            together=shared(self.broker)
            fence=self.broker.executor_fence(profile) if together else self.broker.executor_fence()
            warm=together and observed['model_loaded'] and observed.get('last_request_id')
            if (observed['active_jobs']!=0 or (observed['model_loaded'] and not warm)
                    or (not warm and observed.get('gpu_release_confirmed') is not True)
                    or fence is not None):
                raise RuntimeError('voice GPU not unambiguously idle')
        request_id=str(uuid.uuid4())
        encoded=PREFIX+profile+'|'+request_id
        self.broker.set_executor_fence(encoded,self.job_id)
        claim=Claim(request_id,deadline)
        if warm:claim.previous_id=observed['last_request_id']
        # The fence precedes upload and survives timeout/process restart.
        try:
            claim.remaining()
            yield claim
        finally:
            # Before entering HTTP transport there can be no remote request.
            # After transport starts, uncertainty still requires worker proof.
            if not claim.upload_started:
                self.broker.clear_executor_fence(encoded)
            # HTTP response may arrive just before worker's finally clears
            # active_jobs/records last_request_id; allow that bounded race.
            with self.span('worker_release'):
                for _ in range(10 if claim.upload_started else 0):
                    if reconcile(self.broker,{'request_id':encoded,'job_id':self.job_id}):break
                    try:
                        observed=status(profile)
                        if observed['active_jobs']==0:break
                    except Exception:break
                    time.sleep(.1)
