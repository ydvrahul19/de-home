"""Kinesis consumer: reads every shard, yields batches, checkpoints on request.

Usage:
    for batch in consumer.batches():
        write_somewhere(batch.records)      # must be durable
        consumer.commit(batch)              # only now advance the checkpoint

Handled: shard discovery (paginated), resume from checkpoint, throttling (backoff),
expired iterators (re-seek), closed shards (resharding), idle shutdown.
"""
from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from datetime import datetime
from typing import Callable, Iterator

from botocore.exceptions import ClientError

from .checkpoint import CheckpointStore
from .config import Settings

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class KinesisRecord:
    sequence_number: str
    partition_key: str
    arrival_time: datetime
    data: bytes


@dataclass(frozen=True)
class Batch:
    shard_id: str
    records: list[KinesisRecord]

    @property
    def last_sequence_number(self) -> str:
        return self.records[-1].sequence_number


class KinesisConsumer:
    def __init__(
        self,
        settings: Settings,
        client,
        checkpoints: CheckpointStore,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.s = settings
        self.client = client
        self.checkpoints = checkpoints
        self._sleep, self._clock = sleep, clock
        # shard_id -> last sequence number *read* (in memory; resume point on iterator expiry)
        self._position: dict[str, str | None] = {}
        self.stats = {"records": 0, "get_records_calls": 0, "throttled": 0, "reseeks": 0}

    # ---- shard + iterator management ------------------------------------------------
    def list_shards(self) -> list[str]:
        ids: list[str] = []
        kwargs: dict = {"StreamName": self.s.stream_name}
        while True:
            resp = self.client.list_shards(**kwargs)
            ids += [sh["ShardId"] for sh in resp["Shards"]]
            token = resp.get("NextToken")
            if not token:
                return ids
            kwargs = {"NextToken": token}  # NextToken cannot be combined with StreamName

    def _iterator(self, shard_id: str) -> str:
        seq = self._position.get(shard_id) or self.checkpoints.get(shard_id)
        args: dict = {"StreamName": self.s.stream_name, "ShardId": shard_id}
        if seq:
            args.update(ShardIteratorType="AFTER_SEQUENCE_NUMBER", StartingSequenceNumber=seq)
        else:
            args.update(ShardIteratorType="TRIM_HORIZON")  # first run: read from the start
        return self.client.get_shard_iterator(**args)["ShardIterator"]

    # ---- main loop ------------------------------------------------------------------
    def batches(
        self,
        on_tick: Callable[[], None] | None = None,
        should_stop: Callable[[], bool] | None = None,
    ) -> Iterator[Batch]:
        """Yield batches until idle for `idle_timeout_s` (never, if it is 0) or until
        `should_stop()` is true. `on_tick` runs after every polling pass, even when no
        data arrived, so callers can do time-based work (e.g. flush stale buffers)."""
        iterators: dict[str, str] = {}
        for sid in self.list_shards():
            iterators[sid] = self._iterator(sid)
            self._position[sid] = self.checkpoints.get(sid)
        log.info("Consuming %d shard(s): %s", len(iterators), sorted(iterators))

        last_data_at = self._clock()
        backoff = 0.0
        while iterators and not (should_stop and should_stop()):
            caught_up_all = True
            for sid in list(iterators):
                try:
                    self.stats["get_records_calls"] += 1
                    resp = self.client.get_records(
                        ShardIterator=iterators[sid], Limit=self.s.get_records_limit
                    )
                except ClientError as exc:
                    code = exc.response["Error"]["Code"]
                    if code == "ProvisionedThroughputExceededException":
                        self.stats["throttled"] += 1
                        backoff = min(max(backoff * 2, 0.5), 8.0)
                        log.warning("Throttled on %s, backing off %.1fs", sid, backoff)
                        self._sleep(backoff)
                        caught_up_all = False
                        continue
                    if code == "ExpiredIteratorException":
                        self.stats["reseeks"] += 1
                        log.warning("Iterator expired on %s, re-seeking", sid)
                        iterators[sid] = self._iterator(sid)
                        caught_up_all = False
                        continue
                    raise
                backoff = 0.0

                recs = resp.get("Records", [])
                if recs:
                    batch = Batch(
                        sid,
                        [
                            KinesisRecord(
                                r["SequenceNumber"], r["PartitionKey"], r["ApproximateArrivalTimestamp"], r["Data"]
                            )
                            for r in recs
                        ],
                    )
                    self._position[sid] = batch.last_sequence_number
                    self.stats["records"] += len(recs)
                    last_data_at = self._clock()
                    yield batch

                nxt = resp.get("NextShardIterator")
                if nxt is None:  # shard closed (split/merge) and fully read
                    log.info("Shard %s closed; dropping", sid)
                    del iterators[sid]
                    continue
                iterators[sid] = nxt
                # Behind the tip, or just got data => poll again promptly, don't count as idle.
                if recs or resp.get("MillisBehindLatest", 0) > 0:
                    caught_up_all = False

            if on_tick:
                on_tick()
            if not iterators:
                break
            idle_for = self._clock() - last_data_at
            if caught_up_all and self.s.idle_timeout_s and idle_for >= self.s.idle_timeout_s:
                log.info("Idle for %.0fs; stopping.", idle_for)
                return
            self._sleep(self.s.poll_interval_s)

    def commit(self, batch: Batch) -> None:
        """Call AFTER the batch is durably stored downstream."""
        self.commit_sequence(batch.shard_id, batch.last_sequence_number)

    def commit_sequence(self, shard_id: str, sequence_number: str) -> None:
        """Checkpoint up to (and including) this sequence number. Used by writers that
        buffer several batches and flush them as one file."""
        self.checkpoints.put(shard_id, sequence_number)
