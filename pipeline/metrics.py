"""Per-stage measurement: wall time, peak working set (OS peak plus a 20 Hz sampler) and bytes read/written."""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field

import psutil


@dataclass
class StageMetrics:
    seconds: float = 0.0
    peak_rss_mb: float = 0.0          # OS-reported peak working set of the whole process (includes imports)
    sampled_peak_rss_mb: float = 0.0  # max RSS seen by the sampler during the stage
    io_read_mb: float = 0.0           # bytes the process asked the OS to read during the stage
    io_write_mb: float = 0.0
    extra: dict = field(default_factory=dict)

    def as_dict(self) -> dict:
        return {"seconds": round(self.seconds, 3), "peak_rss_mb": round(self.peak_rss_mb, 1),
                "sampled_peak_rss_mb": round(self.sampled_peak_rss_mb, 1),
                "io_read_mb": round(self.io_read_mb, 1), "io_write_mb": round(self.io_write_mb, 1), **self.extra}


def _peak_mb(p: psutil.Process) -> float:
    mi = p.memory_info()
    return getattr(mi, "peak_wset", mi.rss) / 1e6


class Measure:
    """Context manager. Usage: with Measure() as m: ...; then m.metrics."""

    def __init__(self, limit_mb: float | None = None):
        self.p = psutil.Process()
        self.metrics = StageMetrics()
        self._stop = threading.Event()
        self._max = 0.0
        import os
        env = os.environ.get("PIPELINE_RSS_LIMIT_MB")
        self.limit_mb = limit_mb or (float(env) if env else None)

    def _sample(self) -> None:
        while not self._stop.is_set():
            rss = self.p.memory_info().rss / 1e6
            self._max = max(self._max, rss)
            if self.limit_mb and rss > self.limit_mb:      # safety guard for the shared PC
                import os
                print(f"MEMORY GUARD: rss {rss:.0f} MB above limit {self.limit_mb:.0f} MB, aborting", flush=True)
                os._exit(99)
            time.sleep(0.05)

    def __enter__(self) -> "Measure":
        self._io0 = self.p.io_counters()
        self._t0 = time.perf_counter()
        self._th = threading.Thread(target=self._sample, daemon=True)
        self._th.start()
        return self

    def __exit__(self, *exc) -> None:
        self.metrics.seconds = time.perf_counter() - self._t0
        self._stop.set()
        self._th.join()
        io1 = self.p.io_counters()
        self.metrics.io_read_mb = (io1.read_bytes - self._io0.read_bytes) / 1e6
        self.metrics.io_write_mb = (io1.write_bytes - self._io0.write_bytes) / 1e6
        self.metrics.peak_rss_mb = _peak_mb(self.p)
        self.metrics.sampled_peak_rss_mb = self._max
