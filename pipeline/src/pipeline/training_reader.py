"""How a training job consumes the pipeline's output.

    python -m pipeline.training_reader            # demo against the docker-compose stack

Shows the access patterns the storage layout was designed for:
  * column projection  - read only the columns you need (content/title), not the whole file
  * partition pruning  - `ingest_date` filter skips whole folders (incremental retraining)
  * predicate pushdown - filters on word_count use Parquet min/max statistics
  * streaming batches  - bounded memory, whatever the dataset size
  * deterministic split - hash(article_id), stable across re-runs/retrains => no leakage
"""
from __future__ import annotations

import zlib
from datetime import date
from typing import Iterator

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds
import pyarrow.fs as pafs

from .config import Settings, load_settings

VAL_PERCENT = 5


def s3_filesystem(s: Settings) -> pafs.S3FileSystem:
    kw = dict(access_key=s.access_key, secret_key=s.secret_key, region=s.region)
    if s.endpoint_url:
        scheme, _, host = s.endpoint_url.partition("://")
        kw.update(endpoint_override=host, scheme=scheme)
    return pafs.S3FileSystem(**kw)


def open_dataset(s: Settings) -> ds.Dataset:
    """Lazily opens everything under s3://bucket/articles (reads only file footers)."""
    return ds.dataset(
        f"{s.bucket_name}/{s.output_prefix}",
        filesystem=s3_filesystem(s),
        format="parquet",
        # exposes `ingest_date` as a real DATE column (default inference gives a string)
        partitioning=ds.partitioning(pa.schema([("ingest_date", pa.date32())]), flavor="hive"),
    )


def split_of(article_id: str) -> str:
    """Deterministic train/val assignment from the id alone."""
    return "val" if zlib.crc32(article_id.encode()) % 100 < VAL_PERCENT else "train"


def iter_training_batches(
    dataset: ds.Dataset,
    split: str = "train",
    batch_size: int = 64,
    since: date | None = None,           # e.g. only data ingested since the last training run
    min_words: int = 0,
    max_words: int | None = None,
    columns: tuple[str, ...] = ("article_id", "content", "title"),
) -> Iterator[dict[str, list]]:
    """Yield dicts of equal-length lists. Training pairs: content -> title (headline as the
    summary target, since the stream carries no human-written summaries - see README)."""
    flt = pc.field("word_count") >= min_words
    if max_words is not None:
        flt &= pc.field("word_count") <= max_words
    if since is not None:
        flt &= pc.field("ingest_date") >= since
    cols = list(dict.fromkeys(("article_id", *columns)))
    for rb in dataset.scanner(columns=cols, filter=flt, batch_size=batch_size).to_batches():
        d = rb.to_pydict()
        keep = [i for i, a in enumerate(d["article_id"]) if split_of(a) == split]
        if keep:
            yield {k: [v[i] for i in keep] for k, v in d.items()}


def main() -> None:
    s = load_settings()
    dataset = open_dataset(s)
    total = dataset.count_rows()
    print(f"dataset: {total} rows, {len(dataset.files)} files, columns={dataset.schema.names}")
    for split in ("train", "val"):
        n = sum(len(b["article_id"]) for b in iter_training_batches(dataset, split))
        print(f"  {split}: {n} rows")
    first = next(iter_training_batches(dataset, "train", batch_size=4))
    print("sample:", {k: (v[0][:60] if isinstance(v[0], str) else v[0]) for k, v in first.items()})


if __name__ == "__main__":
    main()
