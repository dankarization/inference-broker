#!/usr/bin/env python3
"""Canonical STT prompt generation and deterministic transcript normalization."""

from __future__ import annotations

import argparse
import json
import re
import sys
import unicodedata
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

DEFAULT_GLOSSARY_PATH = (
    Path(__file__).resolve().parents[1] / "config" / "stt-glossary.json"
)
WHISPER_PROMPT_TOKEN_BUDGET = 223
FASTER_WHISPER_BACKEND = "faster-whisper"
OPENAI_BACKEND = "gpt-4o-mini-transcribe"
CLOUD_PROMPT_LABEL = "Возможные точные написания терминов"
CLOUD_PROMPT_CONTEXT = (
    "Речь может быть на русском, английском или другом языке. "
    f"{CLOUD_PROMPT_LABEL}, только если они произнесены: "
)
LEGACY_PROMPT_LABEL = "Канонические названия: "
LEGACY_PROMPT_CONTEXT = (
    "Это аудиозапись речи на русском и других языках. "
    "Сохраняй язык, пунктуацию и точное написание имён, названий и "
    "технических терминов. "
)
PROMPT_ECHO_INSTRUCTION_TOKENS = 5
PROMPT_ECHO_CANONICAL_RUN = 4
PROMPT_ECHO_CANONICAL_DENSITY_TERMS = 6
PROMPT_ECHO_CANONICAL_DENSITY = 0.70
PROMPT_RECOVERY_MAX_CANONICAL_TERMS = 5
PROMPT_RECOVERY_MIN_FUZZY_TOKEN_LENGTH = 5
TOKEN_PATTERN = re.compile(r"[^\W_]+", flags=re.UNICODE)
INVALID_TRANSCRIPT_UNICODE = "invalid_transcript_unicode"


def transcript_has_invalid_unicode(text: str) -> bool:
    """Reject replacement characters and unpaired surrogates before publication."""
    if "\ufffd" in text:
        return True
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        return True
    return False


class TextPolicyError(RuntimeError):
    """The glossary or derived prompt is not safe to publish."""


@dataclass(frozen=True)
class GlossaryTerm:
    canonical: str
    aliases: tuple[str, ...]
    variants: tuple[str, ...]
    replace_mode: str


class TextPolicy:
    """One loaded glossary shared by prompting and post-ASR normalization."""

    def __init__(self, *, version: int, language: str, terms: Sequence[GlossaryTerm]):
        if version < 1 or not language or not terms:
            raise TextPolicyError("invalid glossary metadata")
        self.version = version
        self.language = language
        self.terms = tuple(terms)
        self.canonical_names = tuple(term.canonical for term in self.terms)
        if any(not name.strip() for name in self.canonical_names):
            raise TextPolicyError("canonical names must be non-empty")
        if len({name.casefold() for name in self.canonical_names}) != len(
            self.canonical_names
        ):
            raise TextPolicyError("canonical names must be unique")

        replacements: dict[str, str | None] = {}
        spellings: dict[str, str] = {}
        for term in self.terms:
            if term.replace_mode not in {"safe", "review_only"}:
                raise TextPolicyError("unsupported replace_mode")
            candidates: list[tuple[str, str | None]] = [
                (term.canonical, term.canonical),
                *((alias, term.canonical) for alias in term.aliases),
            ]
            candidates.extend(
                (variant, term.canonical if term.replace_mode == "safe" else None)
                for variant in term.variants
            )
            for candidate, replacement in candidates:
                candidate = candidate.strip()
                if not candidate:
                    raise TextPolicyError("replacement candidates must be non-empty")
                key = candidate.casefold()
                if key in replacements and replacements[key] != replacement:
                    raise TextPolicyError(
                        "one spelling maps to multiple canonical names"
                    )
                replacements[key] = replacement
                spellings.setdefault(key, candidate)

        ordered = sorted(
            spellings.values(), key=lambda value: (-len(value), value.casefold())
        )
        self._replacements = replacements
        self._replacement_pattern = re.compile(
            r"(?<!\w)(?:"
            + "|".join(re.escape(value) for value in ordered)
            + r")(?!\w)",
            flags=re.IGNORECASE,
        )
        canonical_dictionary = ", ".join(self.canonical_names) + "."
        # faster-whisper feeds initial_prompt back as prior transcript tokens.
        # Keep it transcript-like: a spelling dictionary, never instructions.
        self.faster_whisper_prompt = canonical_dictionary
        # gpt-4o-mini-transcribe supports unstructured transcription context.
        # State generic multilingual context and keep all names canonical-only.
        self.cloud_prompt = CLOUD_PROMPT_CONTEXT + canonical_dictionary
        # Compatibility for callers deployed with the first glossary rollout.
        # New code must choose the backend-specific attribute above.
        self.initial_prompt = self.cloud_prompt
        self._canonical_token_sequences = tuple(
            tuple(
                dict.fromkeys(
                    self._tokens(spelling)
                    for spelling in (
                        term.canonical,
                        *term.aliases,
                        *term.variants,
                    )
                )
            )
            for term in self.terms
        )
        self._canonical_name_token_sequences = tuple(
            self._tokens(term.canonical) for term in self.terms
        )
        self._prompt_label_token_sequences = (
            self._tokens(LEGACY_PROMPT_LABEL),
            self._tokens(CLOUD_PROMPT_LABEL),
        )
        self._instruction_signatures = (
            self._tokens(LEGACY_PROMPT_CONTEXT + LEGACY_PROMPT_LABEL),
            self._tokens(CLOUD_PROMPT_CONTEXT),
        )

    @classmethod
    def from_path(cls, path: Path = DEFAULT_GLOSSARY_PATH) -> TextPolicy:
        try:
            payload = json.loads(Path(path).read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise TextPolicyError("unable to load glossary") from exc
        try:
            raw_terms = payload["terms"]
            if not isinstance(raw_terms, list):
                raise TextPolicyError("glossary terms must be an array")
            terms = [parse_glossary_term(item) for item in raw_terms]
            return cls(
                version=int(payload["version"]),
                language=str(payload["language"]),
                terms=terms,
            )
        except TextPolicyError:
            raise
        except (KeyError, TypeError, ValueError) as exc:
            raise TextPolicyError("invalid glossary schema") from exc

    def normalize(self, text: str) -> str:
        if not isinstance(text, str):
            raise TextPolicyError("transcript must be text")

        def replace(match: re.Match[str]) -> str:
            replacement = self._replacements.get(match.group(0).casefold())
            return match.group(0) if replacement is None else replacement

        return self._replacement_pattern.sub(replace, text)

    @staticmethod
    def _tokens(text: str) -> tuple[str, ...]:
        normalized = unicodedata.normalize("NFKC", text).casefold()
        return tuple(TOKEN_PATTERN.findall(normalized))

    def prompt_echo_reason(self, text: str) -> str | None:
        """Classify known prompt leakage without publishing transcript content.

        A positive result is suspicion, not proof. Prompted callers must recover
        with an unprompted transcription or fail/fall through; they must never
        delete matching text from the candidate and publish the remainder.
        """

        if not isinstance(text, str):
            raise TextPolicyError("transcript must be text")
        tokens = self._tokens(text)
        if not tokens:
            return None

        candidate_ngrams = {
            tokens[index : index + PROMPT_ECHO_INSTRUCTION_TOKENS]
            for index in range(
                max(0, len(tokens) - PROMPT_ECHO_INSTRUCTION_TOKENS + 1)
            )
        }
        for signature in self._instruction_signatures:
            for index in range(
                max(0, len(signature) - PROMPT_ECHO_INSTRUCTION_TOKENS + 1)
            ):
                if (
                    signature[index : index + PROMPT_ECHO_INSTRUCTION_TOKENS]
                    in candidate_ngrams
                ):
                    return "prompt_instruction_overlap"

        for label_tokens in self._prompt_label_token_sequences:
            label_length = len(label_tokens)
            if any(
                tokens[index : index + label_length] == label_tokens
                for index in range(max(0, len(tokens) - label_length + 1))
            ):
                return "prompt_instruction_overlap"

        matches_by_start = tuple(
            tuple(
                (index, sequence)
                for index, sequences in enumerate(self._canonical_token_sequences)
                for sequence in sequences
                if sequence
                and tokens[cursor : cursor + len(sequence)] == sequence
            )
            for cursor in range(len(tokens))
        )
        ordered_runs: dict[tuple[int, int], int] = {}
        for start, matches in enumerate(matches_by_start):
            for index, sequence in matches:
                end = start + len(sequence)
                ordered_run = ordered_runs.get((start, index - 1), 0) + 1
                ordered_runs[(end, index)] = max(
                    ordered_runs.get((end, index), 0),
                    ordered_run,
                )
                if ordered_run >= PROMPT_ECHO_CANONICAL_RUN:
                    return "prompt_canonical_sequence"

        matched_terms: list[tuple[int, int, int]] = []
        matched_tokens = 0
        cursor = 0
        while cursor < len(tokens):
            matches = matches_by_start[cursor]
            if not matches:
                cursor += 1
                continue
            index, sequence = max(matches, key=lambda item: len(item[1]))
            matched_terms.append((index, cursor, cursor + len(sequence)))
            matched_tokens += len(sequence)
            cursor += len(sequence)

        if (
            len({index for index, _start, _end in matched_terms})
            >= PROMPT_ECHO_CANONICAL_DENSITY_TERMS
            and matched_tokens / len(tokens) >= PROMPT_ECHO_CANONICAL_DENSITY
        ):
            return "prompt_canonical_density"
        return None

    def prompt_recovery_corroborates(
        self,
        prompted_text: str,
        recovery_text: str,
    ) -> bool:
        """Return whether an independent retry confirms a short term sequence.

        This is deliberately stricter than fuzzy normalization. Every token
        must remain in the same position; at most one alphabetic token may
        differ by one character, and that token must be part of a canonical
        name in the prompted candidate. Long/dense glossary output is never
        corroborated by this path.
        """

        prompted_tokens = self._tokens(prompted_text)
        recovery_tokens = self._tokens(recovery_text)
        if not prompted_tokens or len(prompted_tokens) != len(recovery_tokens):
            return False

        canonical_positions: set[int] = set()
        matched_terms: set[int] = set()
        for start in range(len(prompted_tokens)):
            for index, sequence in enumerate(self._canonical_name_token_sequences):
                candidate = prompted_tokens[start : start + len(sequence)]
                if sequence and candidate == sequence:
                    matched_terms.add(index)
                    canonical_positions.update(range(start, start + len(sequence)))

        if not (
            PROMPT_ECHO_CANONICAL_RUN
            <= len(matched_terms)
            <= PROMPT_RECOVERY_MAX_CANONICAL_TERMS
        ):
            return False

        fuzzy_differences = 0
        for index, (prompted_token, recovery_token) in enumerate(
            zip(prompted_tokens, recovery_tokens)
        ):
            if prompted_token == recovery_token:
                continue
            if (
                index not in canonical_positions
                or len(prompted_token) < PROMPT_RECOVERY_MIN_FUZZY_TOKEN_LENGTH
                or len(prompted_token) != len(recovery_token)
                or not prompted_token.isalpha()
                or not recovery_token.isalpha()
                or sum(
                    left != right
                    for left, right in zip(prompted_token, recovery_token)
                )
                != 1
            ):
                return False
            fuzzy_differences += 1
            if fuzzy_differences > 1:
                return False
        return True

    def select_prompt_echo_recovery(
        self,
        prompted_text: str,
        recovery_text: str,
        prompted_reason: str,
    ) -> tuple[str | None, str]:
        """Select one publishable candidate after a prompt-echo retry."""

        if (
            prompted_reason == "prompt_canonical_sequence"
            and self.prompt_recovery_corroborates(prompted_text, recovery_text)
        ):
            return prompted_text, "prompted_corroborated"
        if self.prompt_echo_reason(recovery_text):
            return None, "prompt_echo_recovery_rejected"
        return recovery_text, "promptless_recovery"

    def prompt_for_backend(self, backend: str) -> str:
        if backend == FASTER_WHISPER_BACKEND:
            return self.faster_whisper_prompt
        if backend == OPENAI_BACKEND:
            return self.cloud_prompt
        raise TextPolicyError("unsupported prompt backend")

    def validate_prompt_budget(
        self,
        token_counter: Callable[[str], int],
        *,
        max_tokens: int = WHISPER_PROMPT_TOKEN_BUDGET,
    ) -> int:
        if max_tokens <= 0:
            raise TextPolicyError("prompt token budget must be positive")
        token_count = token_counter(" " + self.faster_whisper_prompt.strip())
        if token_count > max_tokens:
            raise TextPolicyError(
                f"initial prompt uses {token_count} tokens; limit is {max_tokens}"
            )
        return token_count


def parse_glossary_term(item: object) -> GlossaryTerm:
    if not isinstance(item, dict):
        raise TextPolicyError("glossary terms must be objects")
    canonical = item.get("canonical")
    replace_mode = item.get("replace_mode")
    if not isinstance(canonical, str) or not isinstance(replace_mode, str):
        raise TextPolicyError("canonical and replace_mode must be strings")

    arrays: dict[str, tuple[str, ...]] = {}
    for name in ("aliases", "variants"):
        value = item.get(name, [])
        if not isinstance(value, list) or any(
            not isinstance(candidate, str) for candidate in value
        ):
            raise TextPolicyError(f"{name} must be an array of strings")
        arrays[name] = tuple(value)
    return GlossaryTerm(
        canonical=canonical,
        aliases=arrays["aliases"],
        variants=arrays["variants"],
        replace_mode=replace_mode,
    )


def whisper_token_counter(model_dir: Path) -> Callable[[str], int]:
    try:
        from faster_whisper import WhisperModel
    except ImportError as exc:
        raise TextPolicyError(
            "faster-whisper is required for token validation"
        ) from exc
    try:
        model = WhisperModel(
            str(model_dir),
            device="cpu",
            compute_type="int8",
            cpu_threads=1,
            local_files_only=True,
        )
    except Exception as exc:
        raise TextPolicyError("unable to load the Whisper tokenizer") from exc

    def count(text: str) -> int:
        return len(model.hf_tokenizer.encode(text, add_special_tokens=False).ids)

    return count


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--glossary", type=Path, default=DEFAULT_GLOSSARY_PATH, help="canonical JSON"
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    prompt = subparsers.add_parser("prompt", help="render the ASR prompt")
    prompt.add_argument(
        "--backend",
        choices=(FASTER_WHISPER_BACKEND, OPENAI_BACKEND),
        default=FASTER_WHISPER_BACKEND,
    )
    prompt.add_argument("--whisper-model-dir", type=Path)
    prompt.add_argument("--max-tokens", type=int, default=WHISPER_PROMPT_TOKEN_BUDGET)
    subparsers.add_parser("normalize", help="normalize UTF-8 text from stdin")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    try:
        policy = TextPolicy.from_path(args.glossary)
        if args.command == "prompt":
            if args.backend == FASTER_WHISPER_BACKEND:
                if args.whisper_model_dir is None:
                    raise TextPolicyError(
                        "--whisper-model-dir is required for faster-whisper"
                    )
                policy.validate_prompt_budget(
                    whisper_token_counter(args.whisper_model_dir),
                    max_tokens=args.max_tokens,
                )
            print(policy.prompt_for_backend(args.backend))
        else:
            sys.stdout.write(policy.normalize(sys.stdin.read()))
        return 0
    except TextPolicyError as exc:
        print(f"STT text policy failed: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
