"""The pipeline: Kinesis -> enrich -> running average -> Parquet on S3.

Per batch:   parse/enrich -> update average -> buffer
Whenever a shard buffer is due (size/age):  write Parquet to S3, THEN checkpoint.
On idle/SIGTERM: flush everything, checkpoint, report the average.
"""
from __future__ import annotations

import logging
import signal
import threading
from dataclasses import dataclass

from .aws import kinesis_client, s3_client, wait_for_bucket, wait_for_stream
from .checkpoint import CheckpointStore, S3CheckpointStore
from .config import Settings
from .consumer import KinesisConsumer
from .enrich import RunningStats, enrich_batch
from .sink import ParquetS3Sink

log = logging.getLogger(__name__)


@dataclass
class RunSummary:
    word_count_stats: RunningStats
    records_read: int
    records_written: int
    dead_letters: int
    files_written: int


class Pipeline:
    def __init__(self, settings: Settings, kinesis=None, s3=None, checkpoints: CheckpointStore | None = None):
        self.s = settings
        self.kinesis = kinesis or kinesis_client(settings)
        self.s3 = s3 or s3_client(settings)
        self.checkpoints = checkpoints or S3CheckpointStore(
            self.s3, settings.bucket_name, settings.stream_name, settings.checkpoint_prefix
        )
        self.consumer = KinesisConsumer(settings, self.kinesis, self.checkpoints)
        self.sink = ParquetS3Sink(settings, self.s3)
        self.stats = RunningStats()
        self._stop = threading.Event()
        self._counts = {"read": 0, "written": 0, "dead": 0, "files": 0}

    def request_stop(self) -> None:
        self._stop.set()

    def _flush(self, shard_ids: list[str]) -> None:
        for sid in shard_ids:
            res = self.sink.flush(sid)          # 1) durable write ...
            if res:
                self.consumer.commit_sequence(res.shard_id, res.last_sequence_number)  # 2) ... then checkpoint
                self._counts["written"] += res.rows
                self._counts["files"] += 1 if res.key else 0

    def run(self) -> RunSummary:
        wait_for_stream(self.s, self.kinesis)
        wait_for_bucket(self.s, self.s3)
        log.info("Pipeline started: stream=%s -> s3://%s/%s", self.s.stream_name, self.s.bucket_name, self.s.output_prefix)

        for batch in self.consumer.batches(
            on_tick=lambda: self._flush(self.sink.due()),
            should_stop=self._stop.is_set,
        ):
            good, bad = enrich_batch(batch)
            self.stats.add_all(g.word_count for g in good)
            self.sink.add(batch, good, bad)
            self._counts["read"] += len(batch.records)
            self._counts["dead"] += len(bad)
            self._flush(self.sink.due())
            if self._counts["read"] % 500 < len(batch.records):
                log.info("Progress: read=%d | word_count %s", self._counts["read"], self.stats)

        # Normal end (idle or stop request): drain the buffers. NOT done on exceptions -
        # un-checkpointed data is simply re-read on the next start.
        self._flush(self.sink.buffered_shards())
        summary = RunSummary(self.stats, self._counts["read"], self._counts["written"], self._counts["dead"], self._counts["files"])
        log.info("DONE. read=%d written=%d dead_letters=%d files=%d", summary.records_read,
                 summary.records_written, summary.dead_letters, summary.files_written)
        log.info("AVERAGE word_count = %.2f over %d records (%s)", self.stats.mean, self.stats.count, self.stats)
        return summary


def install_signal_handlers(p: Pipeline) -> None:
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: (log.warning("Stop requested; draining..."), p.request_stop()))
