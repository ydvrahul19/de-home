"""AWS client factory and readiness checks."""
from __future__ import annotations

import logging
import time
from typing import Callable

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from .config import Settings

log = logging.getLogger(__name__)

# Short timeouts + a few retries: LocalStack may still be booting when we start.
_BOTO_CFG = Config(
    connect_timeout=5,
    read_timeout=15,
    retries={"max_attempts": 5, "mode": "standard"},
)


def kinesis_client(s: Settings):
    return boto3.client("kinesis", config=_BOTO_CFG, **s.client_kwargs)


def s3_client(s: Settings):
    return boto3.client("s3", config=_BOTO_CFG, **s.client_kwargs)


class ResourceNotReady(TimeoutError):
    pass


def _wait_until(name: str, check: Callable[[], bool], timeout_s: float, poll_s: float) -> None:
    """Poll `check` until it returns True. Connection/API errors count as 'not yet'."""
    deadline = time.monotonic() + timeout_s
    attempt = 0
    while True:
        attempt += 1
        try:
            if check():
                log.info("%s is ready (after %d check(s))", name, attempt)
                return
            log.info("Waiting for %s ...", name)
        except (BotoCoreError, ClientError) as exc:
            log.info("Waiting for %s (%s)", name, type(exc).__name__)
        if time.monotonic() >= deadline:
            raise ResourceNotReady(f"{name} not ready after {timeout_s:.0f}s")
        time.sleep(poll_s)


def wait_for_stream(s: Settings, client=None) -> None:
    """Block until the Kinesis stream exists and is ACTIVE."""
    client = client or kinesis_client(s)

    def check() -> bool:
        try:
            desc = client.describe_stream_summary(StreamName=s.stream_name)
        except client.exceptions.ResourceNotFoundException:
            return False
        return desc["StreamDescriptionSummary"]["StreamStatus"] == "ACTIVE"

    _wait_until(f"Kinesis stream '{s.stream_name}'", check, s.wait_timeout_s, s.wait_poll_s)


def wait_for_bucket(s: Settings, client=None) -> None:
    """Block until the S3 bucket exists."""
    client = client or s3_client(s)

    def check() -> bool:
        try:
            client.head_bucket(Bucket=s.bucket_name)
            return True
        except ClientError as exc:
            if exc.response["Error"]["Code"] in ("404", "NoSuchBucket", "NotFound"):
                return False
            raise

    _wait_until(f"S3 bucket '{s.bucket_name}'", check, s.wait_timeout_s, s.wait_poll_s)
