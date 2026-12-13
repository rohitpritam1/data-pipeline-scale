"""Structured (JSON lines) logging: one object per event, to stderr and to results/logs/pipeline.jsonl."""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

from .config import RESULTS

LOG_FILE = Path(os.environ.get("PIPELINE_LOG_FILE", RESULTS / "logs" / "pipeline.jsonl"))
QUIET = os.environ.get("PIPELINE_QUIET") == "1"


def log(event: str, level: str = "info", **fields) -> None:
    rec = {"ts": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "level": level, "event": event, **fields}
    line = json.dumps(rec, default=str)
    if not QUIET:
        print(line, file=sys.stderr, flush=True)
    LOG_FILE.parent.mkdir(parents=True, exist_ok=True)
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(line + "\n")
