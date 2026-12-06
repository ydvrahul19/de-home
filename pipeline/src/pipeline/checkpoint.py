"""Durable per-shard checkpoints, stored in S3 (no extra infrastructure needed).

A checkpoint = the sequence number of the last record that has been safely written
downstream. On restart we resume AFTER it. Because we checkpoint only after the output
is durable, delivery is at-least-once (a crash between write and checkpoint re-reads
a few records; step 4 makes the output idempotent so duplicates are harmless).
"""
from __future__ import annotations

import json
from typing import Protocol

from botocore.exceptions import ClientError


class CheckpointStore(Protocol):
    def get(self, shard_id: str) -> str | None: ...
    def put(self, shard_id: str, sequence_number: str) -> None: ...


class S3CheckpointStore:
    def __init__(self, s3, bucket: str, stream: str, prefix: str = "_checkpoints"):
        self._s3, self._bucket = s3, bucket
        self._prefix = f"{prefix}/{stream}"

    def _key(self, shard_id: str) -> str:
        return f"{self._prefix}/{shard_id}.json"

    def get(self, shard_id: str) -> str | None:
        try:
            obj = self._s3.get_object(Bucket=self._bucket, Key=self._key(shard_id))
        except ClientError as exc:
            if exc.response["Error"]["Code"] in ("NoSuchKey", "404"):
                return None
            raise
        return json.loads(obj["Body"].read())["sequence_number"]

    def put(self, shard_id: str, sequence_number: str) -> None:
        self._s3.put_object(
            Bucket=self._bucket,
            Key=self._key(shard_id),
            Body=json.dumps({"sequence_number": sequence_number}).encode(),
            ContentType="application/json",
        )


class InMemoryCheckpointStore:
    """For tests."""

    def __init__(self):
        self.data: dict[str, str] = {}

    def get(self, shard_id):
        return self.data.get(shard_id)

    def put(self, shard_id, sequence_number):
        self.data[shard_id] = sequence_number
