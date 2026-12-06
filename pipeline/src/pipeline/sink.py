"""Parquet sink: buffers enriched records per shard and writes them to S3 as large,
partitioned, columnar files.

Layout (Hive-style, understood by pyarrow/Spark/Athena/DuckDB/HF datasets):

    s3://<bucket>/articles/ingest_date=2026-12-07/part-<shard>-<first_seq>.parquet
    s3://<bucket>/dead_letter/ingest_date=2026-12-07/part-<shard>-<first_seq>.parquet

Key design points
* Partition by INGESTION date (from Kinesis arrival time), not publish_date. Publish dates
  are spread over a whole year, so partitioning on them would shatter every flush into
  hundreds of tiny files. Ingest date gives few, big, append-only partitions; publish_date
  stays a column (with Parquet min/max stats) for filtering/splitting train vs. eval.
* IDEMPOTENT writes: the file name is derived from (shard, first sequence number in the
  file) and the partition from the first record's arrival time - both fixed properties of
  the stream. If we crash after writing but before checkpointing, the replay rebuilds the
  file starting at the same record and OVERWRITES the same key: no duplicates, no loss.
  This relies on flush-then-checkpoint being sequential per shard.
* Dead letters are flushed together with the good rows covering the same sequence range,
  so the checkpoint can advance past them safely.
"""
from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable

import pyarrow as pa
import pyarrow.parquet as pq

from .config import Settings
from .consumer import Batch
from .enrich import DeadLetter, EnrichedArticle

log = logging.getLogger(__name__)

SCHEMA_VERSION = "1"

ARTICLE_SCHEMA = pa.schema(
    [
        pa.field("article_id", pa.string(), nullable=False),
        pa.field("title", pa.string()),
        pa.field("author", pa.string()),
        pa.field("publish_date", pa.timestamp("us", tz="UTC")),
        pa.field("content", pa.string(), nullable=False),
        pa.field("word_count", pa.int32(), nullable=False),
        pa.field("char_count", pa.int32(), nullable=False),
        pa.field("sentence_count", pa.int32(), nullable=False),
        pa.field("title_word_count", pa.int32(), nullable=False),
        pa.field("shard_id", pa.string(), nullable=False),
        pa.field("sequence_number", pa.string(), nullable=False),
        pa.field("arrival_time", pa.timestamp("us", tz="UTC"), nullable=False),
    ],
    metadata={"schema_version": SCHEMA_VERSION},
)

DEAD_LETTER_SCHEMA = pa.schema(
    [
        pa.field("shard_id", pa.string()),
        pa.field("sequence_number", pa.string()),
        pa.field("reason", pa.string()),
        pa.field("raw", pa.string()),
    ]
)


@dataclass
class _Buffer:
    first_seq: str
    first_arrival: datetime
    last_seq: str
    created_at: float
    good: list[EnrichedArticle] = field(default_factory=list)
    bad: list[DeadLetter] = field(default_factory=list)
    approx_bytes: int = 0


@dataclass(frozen=True)
class FlushResult:
    shard_id: str
    last_sequence_number: str   # safe to checkpoint once flush() has returned
    rows: int
    dead_letters: int
    key: str | None             # None if there were only dead letters
    bytes_written: int


class ParquetS3Sink:
    def __init__(self, settings: Settings, s3, clock: Callable[[], float] = time.monotonic):
        self.s, self.s3, self._clock = settings, s3, clock
        self._buffers: dict[str, _Buffer] = {}

    # ---- buffering ------------------------------------------------------------------
    def add(self, batch: Batch, good: list[EnrichedArticle], bad: list[DeadLetter]) -> None:
        buf = self._buffers.get(batch.shard_id)
        if buf is None:
            first = batch.records[0]
            buf = self._buffers[batch.shard_id] = _Buffer(
                first.sequence_number, first.arrival_time, batch.last_sequence_number, self._clock()
            )
        buf.last_seq = batch.last_sequence_number
        buf.good += good
        buf.bad += bad
        buf.approx_bytes += sum(len(g.content) + len(g.title) + 200 for g in good)

    def due(self) -> list[str]:
        """Shards whose buffer hit a size or age threshold."""
        now = self._clock()
        return [
            sid
            for sid, b in self._buffers.items()
            if len(b.good) + len(b.bad) >= self.s.flush_max_rows
            or b.approx_bytes >= self.s.flush_max_bytes
            or now - b.created_at >= self.s.flush_max_age_s
        ]

    def buffered_shards(self) -> list[str]:
        return list(self._buffers)

    def pending_rows(self) -> int:
        return sum(len(b.good) + len(b.bad) for b in self._buffers.values())

    # ---- writing --------------------------------------------------------------------
    def flush(self, shard_id: str) -> FlushResult | None:
        """Write the shard's buffer to S3. Returns once data is durable; the caller then
        checkpoints `last_sequence_number`."""
        buf = self._buffers.get(shard_id)
        if buf is None:
            return None
        part = (
            f"ingest_date={buf.first_arrival.astimezone(timezone.utc):%Y-%m-%d}"
            f"/part-{shard_id}-{buf.first_seq}.parquet"
        )
        written = 0
        key = None
        if buf.good:
            key = f"{self.s.output_prefix}/{part}"
            written = self._put(key, self._article_table(buf.good), ARTICLE_SCHEMA)
        if buf.bad:
            self._put(f"{self.s.dead_letter_prefix}/{part}", self._dead_letter_table(buf.bad), DEAD_LETTER_SCHEMA)
        del self._buffers[shard_id]  # only after successful writes (exceptions leave buffer intact)
        res = FlushResult(shard_id, buf.last_seq, len(buf.good), len(buf.bad), key, written)
        log.info("Flushed %s: %d rows, %d dead letters -> %s (%d bytes)", shard_id, res.rows, res.dead_letters, key, written)
        return res

    def flush_all(self) -> list[FlushResult]:
        return [r for sid in list(self._buffers) if (r := self.flush(sid))]

    def _put(self, key: str, table: pa.Table, schema: pa.Schema) -> int:
        sink = pa.BufferOutputStream()
        pq.write_table(
            table,
            sink,
            compression=self.s.parquet_compression,
            row_group_size=10_000,   # row groups = unit of parallel/partial reads
            write_statistics=True,   # min/max per column chunk -> predicate pushdown
        )
        body = sink.getvalue().to_pybytes()
        self.s3.put_object(
            Bucket=self.s.bucket_name, Key=key, Body=body, ContentType="application/vnd.apache.parquet"
        )
        return len(body)

    @staticmethod
    def _article_table(rows: list[EnrichedArticle]) -> pa.Table:
        cols = {f.name: [getattr(r, f.name) for r in rows] for f in ARTICLE_SCHEMA}
        return pa.Table.from_pydict(cols, schema=ARTICLE_SCHEMA)

    @staticmethod
    def _dead_letter_table(rows: list[DeadLetter]) -> pa.Table:
        cols = {f.name: [getattr(r, f.name) for r in rows] for f in DEAD_LETTER_SCHEMA}
        return pa.Table.from_pydict(cols, schema=DEAD_LETTER_SCHEMA)
