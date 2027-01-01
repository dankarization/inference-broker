"""Strict native-word evidence, never clip, pad, drop or invent word timings."""
import math
from numbers import Real

LEGACY_METHOD = 'faster_whisper_native_word_alignment_v1'
LEGACY_PRECISION = 'native_word_alignment_rounded_to_16k_samples'
V2_METHOD = 'faster_whisper_native_word_alignment_v2'
V2_PRECISION = 'native_word_alignment_points_and_intervals_rounded_to_16k_samples'
METHOD = 'faster_whisper_native_word_alignment_v3'
PRECISION = 'native_observed_word_anchor_envelope_rounded_to_16k_samples'
TIMING_PAIRS = frozenset({(LEGACY_METHOD,LEGACY_PRECISION),(V2_METHOD,V2_PRECISION),(METHOD,PRECISION)})


def finite_real(value):
    # NumPy real scalars are native faster-whisper DTW outputs. Do not accept
    # bools, strings, arrays, complex values or arbitrary __float__ objects.
    if isinstance(value,bool) or not isinstance(value,Real):
        raise ValueError('recording_word_numeric_type')
    try:value=float(value)
    except (ValueError,OverflowError):raise ValueError('recording_word_nonfinite') from None
    if not math.isfinite(value):raise ValueError('recording_word_nonfinite')
    return value


def aligned_row(text, words, samples, previous=-1, *, allow_points=True, allow_point_envelope=True):
    if not isinstance(text,str) or not text.strip() or not isinstance(words,list) or not words or len(words)>8192:
        raise ValueError('recording_word_alignment')
    spans=[];previous_end=-1
    for word in words:
        if not isinstance(word,dict) or set(word)!={'start','end','word'}:
            raise ValueError('recording_word_alignment')
        a,b=finite_real(word['start']),finite_real(word['end'])
        if (not (a<=b if allow_points else a<b)
                or not isinstance(word['word'],str) or not word['word'].strip()):
            raise ValueError('recording_word_alignment')
        try:start,end=round(a*16000),round(b*16000)
        except OverflowError:raise ValueError('recording_word_alignment') from None
        if not (0<=start<=end<=samples if allow_points else 0<=start<end<=samples) or start<previous_end:
            raise ValueError('recording_word_alignment')
        spans.append(dict(start_sample=start,end_sample=end,word=word['word']))
        previous_end=end
    # Whitespace-only presentation differences are permitted; no token,
    # punctuation, case, ordering or Unicode normalization is discarded.
    if ' '.join(text.split()) != ' '.join(''.join(w['word'] for w in words).split()):
        raise ValueError('recording_word_text_binding')
    # V3's segment interval is the envelope of OBSERVED ordered anchors,
    # not a claim that any individual point has positive duration.
    if spans[0]['start_sample']>=spans[-1]['end_sample']:
        raise ValueError('recording_word_zero_envelope')
    if not allow_point_envelope and not any(w['start_sample']<w['end_sample'] for w in spans):
        raise ValueError('recording_word_no_interval')
    if spans[0]['start_sample']<previous:
        raise ValueError('recording_word_order')
    return dict(start_sample=spans[0]['start_sample'],end_sample=spans[-1]['end_sample'],text=text,local_speaker=None),spans


def validate_evidence(rows, evidence, samples, *, allow_points=True, allow_point_envelope=True):
    if not isinstance(evidence,list) or len(evidence)!=len(rows):
        raise ValueError('recording_word_alignment')
    previous=-1
    for row,words in zip(rows,evidence):
        if not isinstance(words,list):raise ValueError('recording_word_alignment')
        decoded=[]
        for word in words:
            if (not isinstance(word,dict) or set(word)!={'start_sample','end_sample','word'}
                    or type(word['start_sample']) is not int or type(word['end_sample']) is not int):
                raise ValueError('recording_word_alignment')
            decoded.append(dict(start=word['start_sample']/16000,end=word['end_sample']/16000,word=word['word']))
        expected,_=aligned_row(row['text'],decoded,samples,previous,allow_points=allow_points,allow_point_envelope=allow_point_envelope)
        if row!=expected:raise ValueError('recording_word_alignment')
        previous=row['start_sample']
