import io
import uuid
from datetime import datetime, timezone

import pyarrow.parquet as pq
import pytest

from pipeline.aws import s3_client
from pipeline.config import Settings
from pipeline.consumer import Batch, KinesisRecord
from pipeline.enrich import DeadLetter, EnrichedArticle
from pipeline.sink import ARTICLE_SCHEMA, ParquetS3Sink

ARRIVAL = datetime(2026, 12, 7, 23, 59, tzinfo=timezone.utc)


@pytest.fixture
def env(settings, monkeypatch):
    bucket = f"b-{uuid.uuid4().hex[:8]}"
    monkeypatch.setenv("BUCKET_NAME", bucket)
    s = Settings()
    s3 = s3_client(s)
    s3.create_bucket(Bucket=bucket)
    return s, s3


def art(i, shard="shardId-0", seq=None):
    return EnrichedArticle(f"a{i}", f"T{i}", "Au", datetime(2026, 1, 1, tzinfo=timezone.utc), f"word " * (i + 1),
                           i + 1, 5 * (i + 1), 1, 1, shard, seq or str(100 + i), ARRIVAL)


def batch(seqs, shard="shardId-0"):
    return Batch(shard, [KinesisRecord(q, "p", ARRIVAL, b"{}") for q in seqs])


def keys(s3, bucket):
    return sorted(o["Key"] for o in s3.list_objects_v2(Bucket=bucket).get("Contents", []))


def read(s3, bucket, key):
    return pq.read_table(io.BytesIO(s3.get_object(Bucket=bucket, Key=key)["Body"].read()))


def test_writes_partitioned_parquet_with_exact_schema(env):
    s, s3 = env
    sink = ParquetS3Sink(s, s3)
    sink.add(batch(["100", "101", "102"]), [art(0), art(1), art(2)], [])
    res = sink.flush("shardId-0")
    assert res.key == "articles/ingest_date=2026-12-07/part-shardId-0-100.parquet"
    assert res.last_sequence_number == "102" and res.rows == 3
    t = read(s3, s.bucket_name, res.key)
    assert t.schema.equals(ARTICLE_SCHEMA)
    assert t.column("word_count").to_pylist() == [1, 2, 3]
    assert pq.ParquetFile(io.BytesIO(s3.get_object(Bucket=s.bucket_name, Key=res.key)["Body"].read())
                          ).metadata.row_group(0).column(0).compression == "ZSTD"


def test_multiple_batches_become_one_file(env):
    s, s3 = env
    sink = ParquetS3Sink(s, s3)
    sink.add(batch(["100", "101"]), [art(0), art(1)], [])
    sink.add(batch(["102", "103"]), [art(2), art(3)], [])
    res = sink.flush("shardId-0")
    assert res.rows == 4 and len(keys(s3, s.bucket_name)) == 1


def test_replay_overwrites_same_key_no_duplicates(env):
    """Crash after write but before checkpoint -> rebuild from same first record."""
    s, s3 = env
    first = ParquetS3Sink(s, s3)
    first.add(batch(["100", "101", "102"]), [art(0), art(1), art(2)], [])
    first.flush("shardId-0")
    replay = ParquetS3Sink(s, s3)   # fresh process; different batch boundaries this time
    replay.add(batch(["100", "101"]), [art(0), art(1)], [])
    replay.flush("shardId-0")
    ks = keys(s3, s.bucket_name)
    assert len(ks) == 1 and read(s3, s.bucket_name, ks[0]).num_rows == 2


def test_dead_letters_written_separately_and_advance_checkpoint(env):
    s, s3 = env
    sink = ParquetS3Sink(s, s3)
    dl = DeadLetter("shardId-0", "100", "invalid_json", "junk")
    sink.add(batch(["100"]), [], [dl])
    res = sink.flush("shardId-0")
    assert res.key is None and res.dead_letters == 1 and res.last_sequence_number == "100"
    assert keys(s3, s.bucket_name) == ["dead_letter/ingest_date=2026-12-07/part-shardId-0-100.parquet"]
    assert read(s3, s.bucket_name, keys(s3, s.bucket_name)[0]).to_pylist()[0]["reason"] == "invalid_json"


def test_shards_are_buffered_and_written_independently(env):
    s, s3 = env
    sink = ParquetS3Sink(s, s3)
    sink.add(batch(["1"], "shardId-0"), [art(0, "shardId-0", "1")], [])
    sink.add(batch(["9"], "shardId-1"), [art(1, "shardId-1", "9")], [])
    assert {r.shard_id for r in sink.flush_all()} == {"shardId-0", "shardId-1"}
    assert len(keys(s3, s.bucket_name)) == 2 and sink.pending_rows() == 0


def test_due_by_rows_and_age(env, monkeypatch):
    s0, s3 = env
    monkeypatch.setenv("FLUSH_MAX_ROWS", "3")
    monkeypatch.setenv("FLUSH_MAX_AGE_S", "30")
    now = [0.0]
    sink = ParquetS3Sink(Settings(), s3, clock=lambda: now[0])
    sink.add(batch(["1", "2"]), [art(0), art(1)], [])
    assert sink.due() == []
    now[0] = 31
    assert sink.due() == ["shardId-0"]          # by age
    sink.flush("shardId-0")
    sink.add(batch(["5", "6", "7"]), [art(0), art(1), art(2)], [])
    assert sink.due() == ["shardId-0"]          # by rows


def test_failed_write_keeps_buffer_so_nothing_is_lost(env):
    s, s3 = env

    class Boom:
        def put_object(self, **kw):
            raise RuntimeError("s3 down")

    sink = ParquetS3Sink(s, Boom())
    sink.add(batch(["100"]), [art(0)], [])
    with pytest.raises(RuntimeError):
        sink.flush("shardId-0")
    assert sink.pending_rows() == 1
