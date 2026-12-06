"""Step 1 entrypoint: verify the environment is ready before the pipeline starts.

    python -m pipeline.bootstrap
"""
from __future__ import annotations

import logging
import sys

from .aws import ResourceNotReady, wait_for_bucket, wait_for_stream
from .config import load_settings


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    log = logging.getLogger("bootstrap")
    s = load_settings()
    log.info("endpoint=%s region=%s stream=%s bucket=%s", s.endpoint_url, s.region, s.stream_name, s.bucket_name)
    try:
        wait_for_stream(s)
        wait_for_bucket(s)
    except ResourceNotReady as exc:
        log.error("%s", exc)
        return 1
    log.info("Infrastructure ready.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
