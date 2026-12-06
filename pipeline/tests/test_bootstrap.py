import threading
import time

import pytest

from pipeline.aws import ResourceNotReady, kinesis_client, s3_client, wait_for_bucket, wait_for_stream
from pipeline.config import Settings


def test_settings_read_env_at_call_time(monkeypatch):
    monkeypatch.setenv("STREAM_NAME", "Other")
    monkeypatch.setenv("AWS_ENDPOINT_URL", "")
    s = Settings()
    assert s.stream_name == "Other"
    assert s.endpoint_url is None            # empty => real AWS
    assert "endpoint_url" not in s.client_kwargs


def test_waits_for_late_stream_and_bucket(settings):
    """Producer creates resources AFTER we start waiting - we must not fail."""
    def create_later():
        time.sleep(1.0)
        kinesis_client(settings).create_stream(StreamName=settings.stream_name, ShardCount=1)
        s3_client(settings).create_bucket(Bucket=settings.bucket_name)

    t = threading.Thread(target=create_later)
    t.start()
    wait_for_stream(settings)
    wait_for_bucket(settings)
    t.join()


def test_times_out_when_missing(settings, monkeypatch):
    monkeypatch.setenv("WAIT_TIMEOUT_S", "1")
    monkeypatch.setenv("STREAM_NAME", "DoesNotExist")
    with pytest.raises(ResourceNotReady):
        wait_for_stream(Settings())
