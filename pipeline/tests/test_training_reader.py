import json
import uuid
from datetime import date

import pytest

from pipeline.aws import kinesis_client, s3_client
from pipeline.config import Settings
from pipeline.runner import Pipeline
from pipeline.training_reader import iter_training_batches, open_dataset, split_of

N = 200


@pytest.fixture
def written(settings, monkeypatch):
    sfx = uuid.uuid4().hex[:8]
    for k, v in {"STREAM_NAME": f"st-{sfx}", "BUCKET_NAME": f"bk-{sfx}", "IDLE_TIMEOUT_S": "1",
                 "POLL_INTERVAL_S": "0.01", "FLUSH_MAX_ROWS": "60", "GET_RECORDS_LIMIT": "40"}.items():
        monkeypatch.setenv(k, v)
    s = Settings()
    k, s3 = kinesis_client(s), s3_client(s)
    k.create_stream(StreamName=s.stream_name, ShardCount=1)
    s3.create_bucket(Bucket=s.bucket_name)
    for i in range(N):
        k.put_record(StreamName=s.stream_name, PartitionKey=str(i), Data=json.dumps({
            "article_id": f"id{i}", "title": f"T{i}", "author": "A", "publish_date": "2026-01-01T00:00:00",
            "content": "w " * (i + 1)}).encode())
    Pipeline(s, k, s3).run()
    return s


def test_dataset_discovers_files_and_partition_column(written):
    d = open_dataset(written)
    assert d.count_rows() == N and len(d.files) >= 3
    assert "ingest_date" in d.schema.names


def test_split_is_deterministic_disjoint_and_complete(written):
    d = open_dataset(written)
    tr = {a for b in iter_training_batches(d, "train") for a in b["article_id"]}
    va = {a for b in iter_training_batches(d, "val") for a in b["article_id"]}
    assert not tr & va and len(tr | va) == N and 0 < len(va) < N * 0.2
    assert all(split_of(a) == "val" for a in va)


def test_predicate_pushdown_and_projection(written):
    d = open_dataset(written)
    rows = [b for b in iter_training_batches(d, "train", min_words=50, max_words=60, columns=("content",))]
    ids = [a for b in rows for a in b["article_id"]]
    assert ids and all(50 <= int(a[2:]) + 1 <= 60 for a in ids)
    assert set(rows[0]) == {"article_id", "content"}          # title was never read


def test_since_filter_prunes_by_partition(written):
    d = open_dataset(written)
    assert sum(len(b["article_id"]) for b in iter_training_batches(d, since=date(2100, 1, 1))) == 0
    assert sum(len(b["article_id"]) for b in iter_training_batches(d, "train", since=date(2000, 1, 1))) > 0
