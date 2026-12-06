"""Failure injection: the pipeline must end with every record exactly once in S3,
no matter where it crashes."""
import io
import json
import uuid

import pyarrow.parquet as pq
import pytest

from pipeline.aws import kinesis_client, s3_client
from pipeline.config import Settings
from pipeline.runner import Pipeline

N = 300


class FlakyS3:
    """Proxy that raises on the Nth put_object whose key starts with `prefix`."""

    def __init__(self, real, prefix, fail_on_call):
        self.real, self.prefix, self.fail_on, self.calls = real, prefix, fail_on_call, 0

    def put_object(self, **kw):
        if kw["Key"].startswith(self.prefix):
            self.calls += 1
            if self.calls == self.fail_on:
                raise RuntimeError(f"injected failure on {kw['Key']}")
        return self.real.put_object(**kw)

    def __getattr__(self, name):
        return getattr(self.real, name)


@pytest.fixture
def world(settings, monkeypatch):
    sfx = uuid.uuid4().hex[:8]
    for k, v in {"STREAM_NAME": f"st-{sfx}", "BUCKET_NAME": f"bk-{sfx}", "IDLE_TIMEOUT_S": "1",
                 "POLL_INTERVAL_S": "0.01", "GET_RECORDS_LIMIT": "7", "FLUSH_MAX_ROWS": "50"}.items():
        monkeypatch.setenv(k, v)
    s = Settings()
    k, s3 = kinesis_client(s), s3_client(s)
    k.create_stream(StreamName=s.stream_name, ShardCount=2)
    s3.create_bucket(Bucket=s.bucket_name)
    for i in range(N):
        k.put_record(StreamName=s.stream_name, PartitionKey=str(i), Data=json.dumps({
            "article_id": f"id{i}", "title": "T", "author": "A", "publish_date": "2026-01-01T00:00:00",
            "content": "word " * (i % 40 + 1)}).encode())
    return s, k, s3


def ids(s3, s):
    out = []
    for o in s3.list_objects_v2(Bucket=s.bucket_name, Prefix="articles/").get("Contents", []):
        out += pq.read_table(io.BytesIO(s3.get_object(Bucket=s.bucket_name, Key=o["Key"])["Body"].read()),
                             columns=["article_id"]).column(0).to_pylist()
    return out


def assert_exactly_once(s3, s):
    got = ids(s3, s)
    assert len(got) == N and set(got) == {f"id{i}" for i in range(N)}


def test_baseline_many_files_two_shards(world):
    s, k, s3 = world
    summary = Pipeline(s, k, s3).run()
    assert summary.records_written == N and summary.files_written > 2   # multiple flushes happened
    assert_exactly_once(s3, s)


def test_crash_when_s3_data_write_fails_then_restart(world):
    s, k, s3 = world
    with pytest.raises(RuntimeError):
        Pipeline(s, k, FlakyS3(s3, "articles/", fail_on_call=2)).run()
    Pipeline(s, k, s3).run()
    assert_exactly_once(s3, s)


def test_crash_after_write_before_checkpoint_is_idempotent(world):
    """Worst case for at-least-once: file is in S3 but checkpoint was not saved."""
    s, k, s3 = world
    with pytest.raises(RuntimeError):
        Pipeline(s, k, FlakyS3(s3, "_checkpoints/", fail_on_call=2)).run()
    Pipeline(s, k, s3).run()
    assert_exactly_once(s3, s)          # replayed file overwrote itself; no duplicates


def test_repeated_crashes_still_converge(world):
    s, k, s3 = world
    for n in (1, 2, 3):
        with pytest.raises(RuntimeError):
            Pipeline(s, k, FlakyS3(s3, "articles/", fail_on_call=n)).run()
    Pipeline(s, k, s3).run()
    assert_exactly_once(s3, s)
