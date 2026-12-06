import json
import uuid

import pytest
from botocore.exceptions import ClientError

from pipeline.aws import kinesis_client, s3_client
from pipeline.checkpoint import InMemoryCheckpointStore, S3CheckpointStore
from pipeline.config import Settings
from pipeline.consumer import KinesisConsumer


@pytest.fixture
def stream(settings, monkeypatch):
    """Fresh stream per test (unique name) with 2 shards, to exercise multi-shard reads."""
    name = f"s-{uuid.uuid4().hex[:8]}"
    monkeypatch.setenv("STREAM_NAME", name)
    monkeypatch.setenv("IDLE_TIMEOUT_S", "1")
    monkeypatch.setenv("POLL_INTERVAL_S", "0.01")
    monkeypatch.setenv("GET_RECORDS_LIMIT", "10")
    s = Settings()
    k = kinesis_client(s)
    k.create_stream(StreamName=name, ShardCount=2)
    return s, k


def put(k, s, start, n):
    for i in range(start, start + n):
        k.put_record(StreamName=s.stream_name, Data=json.dumps({"i": i}).encode(), PartitionKey=str(i))


def drain(consumer, commit=True):
    got = []
    for b in consumer.batches():
        got += [json.loads(r.data)["i"] for r in b.records]
        if commit:
            consumer.commit(b)
    return got


def test_reads_everything_across_shards_in_batches(stream):
    s, k = stream
    put(k, s, 0, 35)
    c = KinesisConsumer(s, k, InMemoryCheckpointStore())
    assert sorted(drain(c)) == list(range(35))
    assert c.stats["records"] == 35


def test_resume_from_checkpoint_only_reads_new_records(stream):
    s, k = stream
    store = InMemoryCheckpointStore()
    put(k, s, 0, 20)
    assert sorted(drain(KinesisConsumer(s, k, store))) == list(range(20))
    put(k, s, 20, 5)
    # brand-new consumer (simulates restart) must see ONLY the 5 new records
    assert sorted(drain(KinesisConsumer(s, k, store))) == list(range(20, 25))


def test_uncommitted_batches_are_redelivered(stream):
    """At-least-once: if we crash before commit, the data comes again."""
    s, k = stream
    store = InMemoryCheckpointStore()
    put(k, s, 0, 12)
    first = drain(KinesisConsumer(s, k, store), commit=False)
    again = drain(KinesisConsumer(s, k, store), commit=False)
    assert sorted(first) == sorted(again) == list(range(12))


def test_stops_when_idle(stream):
    s, k = stream
    assert drain(KinesisConsumer(s, k, InMemoryCheckpointStore())) == []


def test_s3_checkpoint_store_roundtrip(settings):
    s3 = s3_client(settings)
    s3.create_bucket(Bucket="cp-bucket")
    st = S3CheckpointStore(s3, "cp-bucket", "strm")
    assert st.get("shardId-0") is None
    st.put("shardId-0", "123")
    assert st.get("shardId-0") == "123"
    st.put("shardId-0", "456")
    assert S3CheckpointStore(s3, "cp-bucket", "strm").get("shardId-0") == "456"


# ---- failure handling with a scripted fake client ---------------------------------
class FakeKinesis:
    def __init__(self, script):
        self.script, self.calls = list(script), 0

    def list_shards(self, **kw):
        return {"Shards": [{"ShardId": "shardId-0"}]}

    def get_shard_iterator(self, **kw):
        return {"ShardIterator": "it"}

    def get_records(self, **kw):
        self.calls += 1
        item = self.script.pop(0) if self.script else {"Records": [], "NextShardIterator": "it", "MillisBehindLatest": 0}
        if isinstance(item, str):
            raise ClientError({"Error": {"Code": item, "Message": "x"}}, "GetRecords")
        return item


def _rec(seq):
    import datetime as dt
    return {"SequenceNumber": seq, "PartitionKey": "p", "ApproximateArrivalTimestamp": dt.datetime.now(), "Data": b"{}"}


def test_throttling_and_expired_iterator_are_retried(monkeypatch):
    monkeypatch.setenv("IDLE_TIMEOUT_S", "1")
    s = Settings()
    fake = FakeKinesis([
        "ProvisionedThroughputExceededException",
        "ExpiredIteratorException",
        {"Records": [_rec("1"), _rec("2")], "NextShardIterator": "it", "MillisBehindLatest": 0},
    ])
    sleeps = []
    ticks = iter(range(0, 1000))
    c = KinesisConsumer(s, fake, InMemoryCheckpointStore(), sleep=sleeps.append, clock=lambda: next(ticks))
    batches = list(c.batches())
    assert [r.sequence_number for b in batches for r in b.records] == ["1", "2"]
    assert c.stats["throttled"] == 1 and c.stats["reseeks"] == 1
    assert 0.5 in sleeps  # backoff happened


def test_unknown_errors_propagate(monkeypatch):
    s = Settings()
    c = KinesisConsumer(s, FakeKinesis(["InternalFailure"]), InMemoryCheckpointStore(), sleep=lambda _: None)
    with pytest.raises(ClientError):
        list(c.batches())


def test_closed_shard_is_dropped(monkeypatch):
    s = Settings()
    fake = FakeKinesis([{"Records": [_rec("1")], "NextShardIterator": None, "MillisBehindLatest": 0}])
    c = KinesisConsumer(s, fake, InMemoryCheckpointStore(), sleep=lambda _: None)
    assert len(list(c.batches())) == 1  # terminates on its own, no idle wait
