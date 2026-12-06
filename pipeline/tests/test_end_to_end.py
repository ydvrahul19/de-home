import io
import json
import uuid

import pyarrow.parquet as pq
import pytest

from pipeline.aws import kinesis_client, s3_client
from pipeline.config import Settings
from pipeline.runner import Pipeline


def article(i, words):
    return {"article_id": f"id{i}", "title": f"Title {i}", "author": "Au", "publish_date": "2026-05-05T01:02:03",
            "content": " ".join(["w"] * words) + "."}


@pytest.fixture
def world(settings, monkeypatch):
    sfx = uuid.uuid4().hex[:8]
    monkeypatch.setenv("STREAM_NAME", f"st-{sfx}")
    monkeypatch.setenv("BUCKET_NAME", f"bk-{sfx}")
    monkeypatch.setenv("IDLE_TIMEOUT_S", "1")
    monkeypatch.setenv("POLL_INTERVAL_S", "0.01")
    monkeypatch.setenv("GET_RECORDS_LIMIT", "7")
    s = Settings()
    k, s3 = kinesis_client(s), s3_client(s)
    k.create_stream(StreamName=s.stream_name, ShardCount=2)
    s3.create_bucket(Bucket=s.bucket_name)
    return s, k, s3


def put(k, s, payloads):
    for i, p in payloads:
        data = p if isinstance(p, bytes) else json.dumps(p).encode()
        k.put_record(StreamName=s.stream_name, Data=data, PartitionKey=str(i))


def all_rows(s3, s, prefix):
    rows = []
    for o in s3.list_objects_v2(Bucket=s.bucket_name, Prefix=prefix).get("Contents", []):
        rows += pq.read_table(io.BytesIO(s3.get_object(Bucket=s.bucket_name, Key=o["Key"])["Body"].read())).to_pylist()
    return rows


def test_full_flow_average_dead_letters_and_restart(world):
    s, k, s3 = world
    good = [(i, article(i, words=i + 1)) for i in range(30)]       # word counts 1..30
    put(k, s, good + [(100, b"garbage"), (101, {"article_id": "x"})])

    summary = Pipeline(s, k, s3).run()
    assert summary.records_read == 32 and summary.records_written == 30 and summary.dead_letters == 2
    assert summary.word_count_stats.mean == pytest.approx(15.5)       # mean(1..30)

    rows = all_rows(s3, s, "articles/")
    assert sorted(r["article_id"] for r in rows) == sorted(f"id{i}" for i in range(30))
    assert {r["word_count"] for r in rows} == set(range(1, 31))
    assert sorted(r["reason"] for r in all_rows(s3, s, "dead_letter/")) == [
        "invalid_json", "missing_or_non_string_field:title"]

    # restart with no new data: nothing re-read, nothing duplicated
    again = Pipeline(s, k, s3).run()
    assert again.records_read == 0 and len(all_rows(s3, s, "articles/")) == 30

    # new data arrives: only the new records are processed
    put(k, s, [(200 + i, article(200 + i, 100)) for i in range(5)])
    third = Pipeline(s, k, s3).run()
    assert third.records_read == 5 and third.word_count_stats.mean == 100
    assert len(all_rows(s3, s, "articles/")) == 35


def test_stop_request_drains_and_checkpoints(world):
    s, k, s3 = world
    put(k, s, [(i, article(i, 3)) for i in range(20)])
    p = Pipeline(s, k, s3)
    p.request_stop()                      # stop before reading anything
    assert p.run().records_read == 0
    assert Pipeline(s, k, s3).run().records_read == 20   # nothing was lost
