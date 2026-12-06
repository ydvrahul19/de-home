"""Run the WHOLE flow without Docker (mock AWS via moto instead of LocalStack).

    cd pipeline && pip install -r requirements-dev.txt && python scripts/demo_local.py

  1. starts an in-process mock AWS (Kinesis + S3)
  2. a thread publishes articles using the provided producer's own generator
     (populate-script/populate_stream.py), in bursts with short pauses, like the real one
  3. the pipeline consumes them and writes Parquet to S3
  4. the training reader reads the result back
It exercises exactly the same pipeline code as `docker-compose up`; only the AWS emulator differs.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import logging
import os
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "pipeline" / "src"))


def load_producer():
    spec = importlib.util.spec_from_file_location("populate_stream", ROOT / "populate-script" / "populate_stream.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bursts", type=int, default=3)
    ap.add_argument("--burst-mb", type=float, default=1.0)
    ap.add_argument("--pause-s", type=float, default=5)
    a = ap.parse_args()

    from moto.server import ThreadedMotoServer
    # Bind AND connect via 127.0.0.1 explicitly: connecting to 0.0.0.0 fails on Windows (WinError 10049).
    server = ThreadedMotoServer(ip_address="127.0.0.1", port=0, verbose=False)
    server.start()
    _, port = server.get_host_and_port()
    os.environ.update(
        AWS_ENDPOINT_URL=f"http://127.0.0.1:{port}", AWS_ACCESS_KEY_ID="test", AWS_SECRET_ACCESS_KEY="test",
        AWS_DEFAULT_REGION="us-east-1", IDLE_TIMEOUT_S=str(a.pause_s * 2 + 3), FLUSH_MAX_AGE_S="5",
    )
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    for noisy in ("botocore", "werkzeug", "moto"):
        logging.getLogger(noisy).setLevel(logging.ERROR)

    import boto3
    from pipeline.aws import kinesis_client, s3_client
    from pipeline.config import load_settings
    from pipeline.runner import Pipeline
    from pipeline import training_reader

    s = load_settings()
    producer = load_producer()
    kinesis, s3 = kinesis_client(s), s3_client(s)
    kinesis.create_stream(StreamName=s.stream_name, ShardCount=1)
    s3.create_bucket(Bucket=s.bucket_name)

    def publish():
        for i in range(a.bursts):
            total, n = 0, 0
            while total < a.burst_mb * 1024 * 1024:
                art = producer.generate_mock_article()
                data = json.dumps(art).encode()
                kinesis.put_record(StreamName=s.stream_name, Data=data, PartitionKey=art["article_id"])
                total, n = total + len(data), n + 1
            print(f"[producer] burst {i + 1}/{a.bursts}: {n} articles", flush=True)
            if i < a.bursts - 1:
                time.sleep(a.pause_s)

    t = threading.Thread(target=publish, daemon=True)
    t.start()
    summary = Pipeline(s, kinesis, s3).run()
    t.join()

    print("\n=== RESULT ===")
    print(f"records read={summary.records_read} written={summary.records_written} files={summary.files_written}")
    print(f"AVERAGE word_count = {summary.word_count_stats.mean:.2f}")
    print("\n=== S3 contents ===")
    for o in s3.list_objects_v2(Bucket=s.bucket_name)["Contents"]:
        print(f"  {o['Key']}  ({o['Size']:,} bytes)")
    print("\n=== Training reader ===")
    training_reader.main()
    server.stop()


if __name__ == "__main__":
    main()
