"""Bounded numeric-only rejection evidence. Not execution/release receipts."""
import hashlib
import json
import logging
from logging.handlers import RotatingFileHandler
import math
from pathlib import Path
import time


def numeric(stage, index, samples, a, b, previous, text_present):
    def number(x):
        return x if type(x) in (int, float) and math.isfinite(x) and abs(x) <= 1000000 else 'invalid_or_large'
    return dict(stage=stage if stage in ('seconds_invalid','seconds_far_outside','sample_grid_or_empty') else 'unknown',
        row=number(index), samples=samples if type(samples) is int and 0 <= samples <= 3840000 else 'invalid_or_large',
        start_seconds=number(a), end_seconds=number(b), previous_start=previous if type(previous) is int and -1 <= previous <= 3840000 else 'invalid_or_large', text_present=bool(text_present))


class NumericRejectionSink:
    def __init__(self, directory):
        self.directory = Path(directory)
        self.logger = None

    def write(self, payload, identity):
        try:
            # Reconstruct allowlist; never log arbitrary dictionaries/strings.
            doc = dict(schema='voice-native-rejection-v1', unix_seconds=round(time.time(), 3),
                       not_a_release_receipt=True, **numeric(payload['stage'],payload['row'],payload['samples'],
                           payload['start_seconds'],payload['end_seconds'],payload['previous_start'],payload['text_present']))
            for key in ('input_sha256','engine_sha256','prompt_sha256','model_config_sha256'):
                value = identity.get(key)
                doc[key] = value if isinstance(value,str) and len(value)==64 and all(x in '0123456789abcdef' for x in value) else None
            if self.logger is None:
                self.directory.mkdir(parents=True, exist_ok=True)
                self.logger = logging.Logger('native-numeric-' + hashlib.sha256(str(self.directory).encode()).hexdigest())
                handler = RotatingFileHandler(self.directory / 'native-rejections.jsonl', maxBytes=65536, backupCount=3, encoding='utf-8')
                self.logger.addHandler(handler)
                self.logger.propagate = False
            self.logger.warning(json.dumps(doc, allow_nan=False, sort_keys=True))
        except Exception:
            # Original rejection remains fail-closed even when disk is unwritable.
            logging.getLogger(__name__).warning('native_numeric_persistence_failed')
