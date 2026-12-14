"""Per-stage measurement: wall time, peak working set (OS peak plus a 20 Hz sampler) and bytes read/written."""
from __future__ import annotations

import sys
import threading
import time
from dataclasses import dataclass, field

import psutil


@dataclass
class StageMetrics:
    seconds: float = 0.0
    peak_rss_mb: float = 0.0          # OS-reported peak memory of the whole process (includes imports), at least the sampled peak
    sampled_peak_rss_mb: float = 0.0  # max RSS seen by the sampler during the stage
    io_read_mb: float = 0.0           # bytes the process asked the OS to read during the stage
    io_write_mb: float = 0.0
    extra: dict = field(default_factory=dict)

    def as_dict(self) -> dict:
        return {"seconds": round(self.seconds, 3), "peak_rss_mb": round(self.peak_rss_mb, 1),
                "sampled_peak_rss_mb": round(self.sampled_peak_rss_mb, 1),
                "io_read_mb": round(self.io_read_mb, 1), "io_write_mb": round(self.io_write_mb, 1), **self.extra}


def maxrss_to_mb(ru_maxrss: int, platform: str) -> float:
    """resource.getrusage(...).ru_maxrss is in kilobytes on Linux and in bytes on macOS."""
    return ru_maxrss * (1.0 if platform == "darwin" else 1024.0) / 1e6


def _os_peak_mb(p: psutil.Process) -> float:
    """Lifetime peak memory of this process as the OS reports it (every stage runs in a fresh process)."""
    mi = p.memory_info()
    if hasattr(mi, "peak_wset"):                      # Windows
        return mi.peak_wset / 1e6
    try:
        import resource                               # Linux and macOS
        return maxrss_to_mb(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss, sys.platform)
    except ImportError:
        return mi.rss / 1e6


def _peak_mb(p: psutil.Process, sampled_mb: float = 0.0) -> float:
    """OS peak, never below what the 20 Hz sampler saw. Without the OS peak the number would be the RSS at the
    end of the stage, after large frames are freed, and would read too low."""
    return max(_os_peak_mb(p), sampled_mb)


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

    def _io(self) -> tuple[int, int]:
        """(bytes read, bytes written). psutil has no io_counters on macOS, so the I/O columns read 0 there."""
        if not hasattr(self.p, "io_counters"):
            return 0, 0
        c = self.p.io_counters()
        return c.read_bytes, c.write_bytes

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
        self._io0 = self._io()
        self._t0 = time.perf_counter()
        self._th = threading.Thread(target=self._sample, daemon=True)
        self._th.start()
        return self

    def __exit__(self, *exc) -> None:
        self.metrics.seconds = time.perf_counter() - self._t0
        self._stop.set()
        self._th.join()
        io1 = self._io()
        self.metrics.io_read_mb = (io1[0] - self._io0[0]) / 1e6
        self.metrics.io_write_mb = (io1[1] - self._io0[1]) / 1e6
        self.metrics.sampled_peak_rss_mb = self._max
        self.metrics.peak_rss_mb = _peak_mb(self.p, self._max)
