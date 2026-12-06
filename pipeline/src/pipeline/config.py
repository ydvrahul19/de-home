"""Central configuration, read from environment variables at call time.

The same image runs in docker-compose (LocalStack), in tests (moto), or against real AWS
(set AWS_ENDPOINT_URL to an empty string).
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    return os.getenv(name, default)


def _endpoint() -> str | None:
    return _env("AWS_ENDPOINT_URL", "http://localstack:4566") or None


@dataclass(frozen=True)
class Settings:
    # --- AWS / LocalStack (empty endpoint => real AWS) ---
    endpoint_url: str | None = field(default_factory=_endpoint)
    region: str = field(default_factory=lambda: _env("AWS_DEFAULT_REGION", "us-east-1"))
    access_key: str = field(default_factory=lambda: _env("AWS_ACCESS_KEY_ID", "test"))
    secret_key: str = field(default_factory=lambda: _env("AWS_SECRET_ACCESS_KEY", "test"))

    # --- Resource names (must match populate_stream.py) ---
    stream_name: str = field(default_factory=lambda: _env("STREAM_NAME", "MyStream"))
    bucket_name: str = field(default_factory=lambda: _env("BUCKET_NAME", "my-bucket"))

    # --- Startup waiting ---
    # The producer container creates the stream and bucket while we are starting,
    # so we wait for them instead of assuming they exist.
    wait_timeout_s: float = field(default_factory=lambda: float(_env("WAIT_TIMEOUT_S", "180")))
    wait_poll_s: float = field(default_factory=lambda: float(_env("WAIT_POLL_S", "2")))

    # --- Consumer ---
    get_records_limit: int = field(default_factory=lambda: int(_env("GET_RECORDS_LIMIT", "500")))
    # Min delay between GetRecords calls on a shard (Kinesis allows 5 calls/s/shard).
    poll_interval_s: float = field(default_factory=lambda: float(_env("POLL_INTERVAL_S", "0.25")))
    # Stop after this long with no new data. The producer pauses 60s between bursts,
    # so this must be well above 60s. 0 = run forever (real streaming mode).
    idle_timeout_s: float = field(default_factory=lambda: float(_env("IDLE_TIMEOUT_S", "150")))
    checkpoint_prefix: str = field(default_factory=lambda: _env("CHECKPOINT_PREFIX", "_checkpoints"))

    # --- Output (Parquet on S3) ---
    # A buffer is flushed to ONE file when any threshold is hit. Real deployments would
    # target 128-512 MB files; defaults are smaller so a 10 MB demo still produces files.
    flush_max_rows: int = field(default_factory=lambda: int(_env("FLUSH_MAX_ROWS", "50000")))
    flush_max_bytes: int = field(default_factory=lambda: int(_env("FLUSH_MAX_BYTES", str(128 * 1024 * 1024))))
    flush_max_age_s: float = field(default_factory=lambda: float(_env("FLUSH_MAX_AGE_S", "30")))
    parquet_compression: str = field(default_factory=lambda: _env("PARQUET_COMPRESSION", "zstd"))
    output_prefix: str = field(default_factory=lambda: _env("OUTPUT_PREFIX", "articles"))
    dead_letter_prefix: str = field(default_factory=lambda: _env("DEAD_LETTER_PREFIX", "dead_letter"))

    @property
    def client_kwargs(self) -> dict:
        kw: dict = {
            "region_name": self.region,
            "aws_access_key_id": self.access_key,
            "aws_secret_access_key": self.secret_key,
        }
        if self.endpoint_url:
            kw["endpoint_url"] = self.endpoint_url
        return kw


def load_settings() -> Settings:
    return Settings()
