# Mini ETL Pipeline: Kinesis → enrich → Parquet on S3 (for summarization-model training)

A streaming pipeline that reads news articles from a Kinesis stream, adds calculated features
(`word_count` and a few others), computes the average `word_count` across all records, and stores the enriched
records in S3 as partitioned, compressed Parquet - a layout built for large-scale ML training reads.

```
 article-publisher ──► Kinesis "MyStream" ──► pipeline ──┬──► s3://my-bucket/articles/ingest_date=YYYY-MM-DD/part-*.parquet
 (provided)            (LocalStack)           (this repo)├──► s3://my-bucket/dead_letter/...      (records that failed validation)
                                                         ├──► s3://my-bucket/_checkpoints/...     (resume position per shard)
                                                         └──► log: "AVERAGE word_count = …"       (not stored, as requested)
```

## 1. Run it

Requirements: Docker + Docker Compose.

```bash
docker-compose up --build          # or: make up
```

What happens: LocalStack starts → the provided publisher creates `MyStream` / `my-bucket` and sends 10 bursts of
~1 MB (≈ 900 articles each) with a 60 s pause between bursts → our `pipeline` container waits for the
stream and bucket, consumes continuously, and writes Parquet files. It stops by itself once the stream has
been silent for 150 s (so a full demo takes roughly 12-15 minutes). Follow it with:

```bash
docker-compose logs -f pipeline     # or: make logs
```

You should see progress lines, `Flushed shardId-…: N rows … -> articles/ingest_date=…/part-….parquet`, and at the end:

```
DONE. read=<N> written=<N> dead_letters=0 files=<F>
AVERAGE word_count = <mean> over <N> records (n=<N> mean=<mean> min=<min> max=<max>)
```

(`<N>` is roughly 9,000-10,000 records; the data is random, so the average varies per run - expect about 138 words.)

**No Docker?** The whole flow also runs with plain Python in ~30 seconds, using an in-process mock AWS
(`moto`) instead of LocalStack, the provided producer's own article generator, the same pipeline code, and the training reader:

```bash
make demo-local        # or: cd pipeline && pip install -r requirements-dev.txt && python scripts/demo_local.py
```

This is a convenience for environments without Docker; the intended target remains `docker-compose up` (LocalStack).

**Inspect the output / simulate a training job** (after, or during, a run):

```bash
docker-compose run --rm pipeline python -m pipeline.training_reader
```

**Run the tests** (no Docker needed; uses an in-process mock AWS server, `moto`):

```bash
make test        # 35 tests: unit, end-to-end, failure injection, training reader
```

**Stop / reset:** `docker-compose down -v`. Stopping the `pipeline` container with SIGTERM drains its buffers
and checkpoints before exiting.

## 2. How it works

| Module (`pipeline/src/pipeline/`) | Responsibility |
|---|---|
| `consumer.py` | Reads all shards (`ListShards`, `GetRecords`), resumes from a checkpoint, handles throttling (exponential backoff), expired iterators (re-seek), closed shards, idle shutdown. |
| `checkpoint.py` | Per-shard "last safely written sequence number", stored in S3 (no extra infrastructure). |
| `enrich.py` | Pure functions: parse → validate → add features. Bad records become *dead letters*, not crashes. `RunningStats` computes the average in O(1) memory. |
| `sink.py` | Buffers per shard, writes large Parquet files with an explicit schema, partitioned by ingest date, with idempotent file names. |
| `runner.py` | The loop: consume → enrich → update average → buffer → **write, then checkpoint**. Graceful drain on SIGTERM. |
| `training_reader.py` | Example of how a training job reads the output efficiently. |
| `aws.py`, `config.py` | Client factory + "wait until the stream/bucket exist" (the producer creates them while we start); all settings via environment variables. |

### Features added to every record
`word_count` (whitespace-separated tokens - the required feature), `char_count`, `sentence_count`,
`title_word_count`, plus lineage: `shard_id`, `sequence_number`, `arrival_time` (lets any training row be traced to its stream record).

### Delivery guarantee: at-least-once reads, effectively-once output
The checkpoint only advances **after** the Parquet file is durably in S3. A crash can therefore re-read records, never lose them.
Output file names are derived from `(shard, first sequence number)` and the partition from the first record's Kinesis
arrival time - both fixed properties of the stream - so a replay rebuilds the same file and **overwrites the same key**
instead of creating duplicates. This is verified by failure-injection tests (S3 write fails; file written but checkpoint
not saved; three crashes in a row) which assert that every record ends up in S3 exactly once.

## 3. Storage design for ML training

| Decision | Why |
|---|---|
| **Parquet** (columnar) with an explicit, typed schema | Training reads only needed columns (e.g. `content`, `title`) - not the whole row. Typed timestamps/ints, no per-row JSON parsing. ~2.5× smaller than the JSON on the stream (zstd). |
| **Large files, not one object per record** | Kinesis delivers small batches, but we buffer per shard and flush on size (rows/bytes) or age (30 s). Thousands of tiny objects are slow to list/open and wasteful on S3. Real deployments should raise the thresholds so files land at ~128-512 MB; defaults are small only so the 10 MB demo yields several files. |
| **Hive partitions `ingest_date=YYYY-MM-DD`** | Understood by pyarrow, Spark, DuckDB, Athena, Hugging Face `datasets`. Enables *incremental retraining* ("only data since the last run") via partition pruning. |
| **Partition by ingest date, not `publish_date`** | The synthetic publish dates are spread over a whole year; partitioning on them would split every flush into hundreds of tiny files. Ingest date gives a few big append-only partitions; `publish_date` stays a column (Parquet min/max stats) so you can still split train/eval by time. |
| **Row groups of 10k rows + column statistics** | Unit of parallel/partial reads; enables predicate pushdown (e.g. `word_count BETWEEN 100 AND 400`). |
| **Dead-letter files** | Malformed records are kept (with a reason code) for inspection instead of silently dropped or crashing the stream. |
| **No central manifest** | A shared manifest becomes a write-contention point and breaks idempotency; the partitioned layout + Parquet footers are already self-describing (`pyarrow.dataset` discovers everything). |

`training_reader.py` demonstrates the read side: column projection, partition pruning (`since=`), predicate pushdown
(`min_words/max_words`), streaming fixed-size batches (bounded memory), and a **deterministic train/val split**
(`crc32(article_id) % 100`) that stays stable across retrains, so an article never leaks from validation into training.
Its batches are plain dicts of lists, so wrapping them in a PyTorch `IterableDataset` or a Hugging Face generator is a few lines.

## 4. Tool choices (and why not Spark/Flink here)

* **Plain Python + boto3 + PyArrow.** The dataset is ~10 MB across one shard. A Spark or Flink cluster would add far more
  operational weight (JVM, cluster, connectors) than the problem justifies, and would be harder to run "locally and offline
  in Docker" within a reviewer's patience. The I/O-bound pipeline is simple enough to make **correctness** (checkpoint ordering,
  idempotency, dead letters, backpressure) the focus, and tests prove it.
* **What I'd use at real scale**, and why the code is shaped to move there:
  * *Many shards / high throughput:* one worker per shard (or the Kinesis Client Library, or Flink's Kinesis source / Spark
    Structured Streaming). The per-shard buffers, per-shard checkpoints and per-shard file names already assume this.
  * `RunningStats` is **mergeable**, so each worker keeps its own and they are combined - the same pattern as a distributed aggregation.
  * *Orchestration of the training side:* a scheduled Metaflow/Airflow job that reads new `ingest_date` partitions.
  * Checkpoints would move to DynamoDB (KCL-style leases) for multi-worker coordination; S3 is ideal for a single worker.
* **Python 3.11** for the new service (the provided publisher image uses 3.8, which is end of life); the publisher is untouched.
* **`boto3` is pinned `<1.36`.** From 1.36 the SDK adds default CRC checksums to S3 uploads, which older S3-compatible servers such as the pinned LocalStack 1.2.0 may not understand. With real AWS the pin can be lifted.

## 5. Assumptions

1. **"Calculated feature" = `word_count`** = number of whitespace-separated tokens of `content` (deterministic, language-agnostic). Extra features are additive.
2. **The average covers valid records in the current run only**; it is logged, not stored (as the task says). After a crash-restart, a few replayed records may be counted twice in that run's average - the stored data is unaffected.
3. **Invalid records** (bad JSON/UTF-8, missing fields, empty content, unparseable date) go to `dead_letter/`; they are excluded from the average. Empty content is rejected because it has nothing to summarize.
4. **Naive timestamps** (the publisher emits them) are interpreted as UTC.
5. **Training target:** the stream has no human-written summaries, so `title` is the natural proxy summary target (content → headline) in the reader example. A real system would join curated summaries later; the schema carries `article_id` for that.
6. **Stopping:** a stream never "ends". The pipeline exits after `IDLE_TIMEOUT_S` (default 150 s - deliberately above the publisher's 60 s pause between bursts). `IDLE_TIMEOUT_S=0` runs forever (true streaming mode).
7. The publisher creates the stream/bucket while our container starts, so the pipeline **waits** (up to 180 s) for both instead of assuming they exist.

## 6. Known limitations / what I'd do next

* One process reads all shards; no shard-split following (closed shards are dropped, children are not discovered mid-run). Fine for 1 shard; at scale use KCL/Flink.
* No small-file compaction job. At steady state with many flushes per day, a periodic compaction of older partitions would merge files toward the target size.
* No schema-evolution tooling beyond a `schema_version` in the Parquet metadata. New features should be added as nullable columns (readers using `pyarrow.dataset` handle this).
* No metrics/alerting; progress is logged. Production would emit throttle counts, iterator age (`MillisBehindLatest`), dead-letter rate and file sizes to CloudWatch/Prometheus.
* No de-duplication of the *same article published twice by the producer* (different Kinesis records with the same `article_id`): this would be done in a downstream compaction/dedup step, keyed on `article_id`.
* The automated tests use `moto` as a stand-in for LocalStack; the provided stack (LocalStack 1.2.0) is the intended run target via `docker-compose up`.

## 7. Configuration (environment variables)

| Variable | Default | Meaning |
|---|---|---|
| `AWS_ENDPOINT_URL` | `http://localstack:4566` | Empty string ⇒ real AWS |
| `STREAM_NAME` / `BUCKET_NAME` | `MyStream` / `my-bucket` | Must match the publisher |
| `IDLE_TIMEOUT_S` | `150` | Stop after this long with no new data (`0` = never) |
| `GET_RECORDS_LIMIT` / `POLL_INTERVAL_S` | `500` / `0.25` | Read batch size / min delay between polls per shard |
| `FLUSH_MAX_ROWS` / `FLUSH_MAX_BYTES` / `FLUSH_MAX_AGE_S` | `50000` / `128 MiB` / `30` | When to write a Parquet file |
| `PARQUET_COMPRESSION` | `zstd` | Any pyarrow codec (`snappy`, `gzip`, …) |
| `OUTPUT_PREFIX` / `DEAD_LETTER_PREFIX` / `CHECKPOINT_PREFIX` | `articles` / `dead_letter` / `_checkpoints` | S3 key prefixes |

## 8. Repository layout

```
docker-compose.yml          LocalStack + publisher (provided) + pipeline (new)
populate-script/            provided publisher (unchanged)
pipeline/
  Dockerfile  requirements*.txt  pytest.ini
  src/pipeline/             consumer, checkpoint, enrich, sink, runner, training_reader, aws, config, main
  tests/                    unit, end-to-end, failure-injection, training-reader tests
pipeline/scripts/demo_local.py   Docker-free end-to-end demo
Makefile                    make test | demo-local | up | down | logs
```
