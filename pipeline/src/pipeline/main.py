"""Container entrypoint:  python -m pipeline.main"""
from __future__ import annotations

import logging
import sys

from .aws import ResourceNotReady
from .config import load_settings
from .runner import Pipeline, install_signal_handlers


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("botocore").setLevel(logging.WARNING)
    p = Pipeline(load_settings())
    install_signal_handlers(p)
    try:
        p.run()
    except ResourceNotReady as exc:
        logging.getLogger("main").error("%s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
