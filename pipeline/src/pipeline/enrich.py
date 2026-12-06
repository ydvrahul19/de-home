"""Parse + validate + enrich Kinesis records. Pure functions: no I/O, easy to test.

Bad records never crash the pipeline: they become DeadLetter objects (step 4 writes
them to a separate S3 prefix) so nothing is silently dropped and good data keeps flowing.
"""
from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass
from datetime import datetime, timezone

from .consumer import Batch, KinesisRecord

REQUIRED_FIELDS = ("article_id", "title", "author", "publish_date", "content")
_SENTENCE_END = re.compile(r"[.!?]+(?:\s|$)")
_MAX_RAW = 4096  # cap stored raw payload of bad records


@dataclass(frozen=True)
class EnrichedArticle:
    # --- original fields ---
    article_id: str
    title: str
    author: str
    publish_date: datetime          # tz-aware (UTC assumed when source is naive)
    content: str
    # --- calculated features ---
    word_count: int                 # THE required feature; averaged across all records
    char_count: int
    sentence_count: int
    title_word_count: int
    # --- lineage (lets us trace/replay a row back to the stream) ---
    shard_id: str
    sequence_number: str
    arrival_time: datetime

    def to_dict(self) -> dict:
        return asdict(self)


@dataclass(frozen=True)
class DeadLetter:
    shard_id: str
    sequence_number: str
    reason: str
    raw: str


def word_count(text: str) -> int:
    """Whitespace-delimited tokens. Simple, deterministic, language-agnostic."""
    return len(text.split())


def _parse_date(value) -> datetime:
    dt = datetime.fromisoformat(value)  # raises ValueError/TypeError if bad
    return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def enrich_record(rec: KinesisRecord, shard_id: str) -> EnrichedArticle | DeadLetter:
    def dead(reason: str) -> DeadLetter:
        return DeadLetter(shard_id, rec.sequence_number, reason, rec.data.decode("utf-8", "replace")[:_MAX_RAW])

    try:
        obj = json.loads(rec.data.decode("utf-8"))
    except UnicodeDecodeError:
        return dead("invalid_utf8")
    except json.JSONDecodeError:
        return dead("invalid_json")
    if not isinstance(obj, dict):
        return dead("not_a_json_object")

    for f in REQUIRED_FIELDS:
        if f not in obj or not isinstance(obj[f], str):
            return dead(f"missing_or_non_string_field:{f}")
    if not obj["article_id"].strip():
        return dead("empty_article_id")
    content = obj["content"].strip()
    if not content:  # nothing to summarize -> useless as a training example
        return dead("empty_content")
    try:
        published = _parse_date(obj["publish_date"])
    except ValueError:
        return dead("invalid_publish_date")

    return EnrichedArticle(
        article_id=obj["article_id"],
        title=obj["title"],
        author=obj["author"],
        publish_date=published,
        content=content,
        word_count=word_count(content),
        char_count=len(content),
        sentence_count=len(_SENTENCE_END.findall(content)) or 1,
        title_word_count=word_count(obj["title"]),
        shard_id=shard_id,
        sequence_number=rec.sequence_number,
        arrival_time=rec.arrival_time if rec.arrival_time.tzinfo else rec.arrival_time.replace(tzinfo=timezone.utc),
    )


def enrich_batch(batch: Batch) -> tuple[list[EnrichedArticle], list[DeadLetter]]:
    good: list[EnrichedArticle] = []
    bad: list[DeadLetter] = []
    for r in batch.records:
        out = enrich_record(r, batch.shard_id)
        (bad if isinstance(out, DeadLetter) else good).append(out)
    return good, bad


class RunningStats:
    """Streaming mean/min/max in O(1) memory. Exact (integer sum), and mergeable, so
    in a distributed setup each worker keeps its own and they are combined at the end."""

    def __init__(self):
        self.count = 0
        self.total = 0
        self.min: int | None = None
        self.max: int | None = None

    def add(self, value: int) -> None:
        self.count += 1
        self.total += value
        self.min = value if self.min is None else min(self.min, value)
        self.max = value if self.max is None else max(self.max, value)

    def add_all(self, values) -> None:
        for v in values:
            self.add(v)

    def merge(self, other: "RunningStats") -> "RunningStats":
        out = RunningStats()
        out.count, out.total = self.count + other.count, self.total + other.total
        mins = [m for m in (self.min, other.min) if m is not None]
        maxs = [m for m in (self.max, other.max) if m is not None]
        out.min, out.max = (min(mins) if mins else None), (max(maxs) if maxs else None)
        return out

    @property
    def mean(self) -> float:
        return self.total / self.count if self.count else 0.0

    def __str__(self) -> str:
        return f"n={self.count} mean={self.mean:.2f} min={self.min} max={self.max}"
