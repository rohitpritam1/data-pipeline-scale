"""Peak memory must be read correctly on every OS (Windows peak working set, Linux KB, macOS bytes)."""
from __future__ import annotations

import sys
import types
from collections import namedtuple

import pytest

from pipeline import metrics

LinuxInfo = namedtuple("LinuxInfo", "rss vms")
WinInfo = namedtuple("WinInfo", "rss vms peak_wset")


class FakeProc:
    def __init__(self, info):
        self._info = info

    def memory_info(self):
        return self._info


def _fake_resource(monkeypatch, ru_maxrss: int):
    mod = types.SimpleNamespace(RUSAGE_SELF=0, getrusage=lambda _w: types.SimpleNamespace(ru_maxrss=ru_maxrss))
    monkeypatch.setitem(sys.modules, "resource", mod)


def test_maxrss_units():
    assert metrics.maxrss_to_mb(2_000_000, "linux") == pytest.approx(2048.0)      # kilobytes
    assert metrics.maxrss_to_mb(2_000_000_000, "darwin") == pytest.approx(2000.0)  # bytes


def test_linux_peak_comes_from_getrusage_not_final_rss(monkeypatch):
    """The old code returned the final RSS here (small, after buffers were freed)."""
    _fake_resource(monkeypatch, 3_000_000)                 # 3 GB peak, in KB
    monkeypatch.setattr(sys, "platform", "linux")
    p = FakeProc(LinuxInfo(rss=200_000_000, vms=1))        # RSS now: 200 MB
    assert metrics._peak_mb(p) == pytest.approx(3072.0)


def test_macos_peak_uses_bytes(monkeypatch):
    _fake_resource(monkeypatch, 3_000_000_000)
    monkeypatch.setattr(sys, "platform", "darwin")
    assert metrics._peak_mb(FakeProc(LinuxInfo(rss=1, vms=1))) == pytest.approx(3000.0)


def test_windows_peak_wset_is_used(monkeypatch):
    p = FakeProc(WinInfo(rss=100_000_000, vms=1, peak_wset=2_500_000_000))
    assert metrics._peak_mb(p) == pytest.approx(2500.0)


def test_peak_is_never_below_the_sampled_peak(monkeypatch):
    p = FakeProc(WinInfo(rss=1, vms=1, peak_wset=1_000_000_000))
    assert metrics._peak_mb(p, sampled_mb=1500.0) == 1500.0


def test_measure_sees_a_real_allocation():
    with metrics.Measure() as m:
        block = bytearray(300 * 1024 * 1024)
        block[::4096] = b"x" * len(block[::4096])          # touch the pages so they count
        del block
    assert m.metrics.peak_rss_mb >= 250
    assert m.metrics.peak_rss_mb >= m.metrics.sampled_peak_rss_mb
