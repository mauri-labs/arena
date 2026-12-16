"""Sample and diff Docker cgroup v2 CPU/memory counters for local benchmarks."""

from __future__ import annotations

import statistics
import subprocess
import time

_MIB = 1024 * 1024
_SAMPLE_KEYS = ("t", "cpu_us", "anon", "current", "rss", "throttled_us")

# One in-container shell: cgroup v2 cpu/memory plus init process VmRSS.
_READ_SCRIPT = (
    "printf '%s\\n' '---cpu.stat---' && cat /sys/fs/cgroup/cpu.stat && "
    "printf '%s\\n' '---memory.current---' && cat /sys/fs/cgroup/memory.current && "
    "printf '%s\\n' '---memory.stat---' && cat /sys/fs/cgroup/memory.stat && "
    "printf '%s\\n' '---status---' && cat /proc/1/status"
)


def sample(container: str) -> dict:
    """Run one docker exec and return a resource sample dict."""
    if not isinstance(container, str) or not container:
        raise ValueError("container must be a non-empty str")

    t0 = time.monotonic()
    proc = subprocess.run(
        ["docker", "exec", container, "sh", "-c", _READ_SCRIPT],
        capture_output=True,
        text=True,
    )
    t1 = time.monotonic()
    if proc.returncode != 0:
        err = (proc.stderr or proc.stdout or "").strip() or f"exit {proc.returncode}"
        raise RuntimeError(f"docker exec failed: {err}")

    sections = _split_sections(proc.stdout)
    try:
        cpu_stat = sections["cpu.stat"]
        memory_current = sections["memory.current"]
        memory_stat = sections["memory.stat"]
        status = sections["status"]
    except KeyError as exc:
        raise ValueError(f"missing cgroup section: {exc.args[0]}") from exc

    out = {
        "t": (t0 + t1) / 2.0,
        "cpu_us": _stat_int(cpu_stat, "usage_usec"),
        "anon": _stat_int(memory_stat, "anon"),
        "current": _single_int(memory_current, "memory.current"),
        "rss": _vm_rss_bytes(status),
        "throttled_us": _stat_int(cpu_stat, "throttled_usec"),
    }
    _validate_sample(out)
    return out


def delta(samples: list[dict]) -> dict:
    """Aggregate consecutive samples into CPU%, memory medians, and throttle ms."""
    if not isinstance(samples, list) or len(samples) < 2:
        raise ValueError("samples must be a list of at least 2 dicts")

    for i, s in enumerate(samples):
        if not isinstance(s, dict):
            raise ValueError(f"sample {i} must be a dict")
        _validate_sample(s)

    for i in range(1, len(samples)):
        prev, cur = samples[i - 1], samples[i]
        if cur["t"] <= prev["t"]:
            raise ValueError("sample timestamps reset or are not increasing")
        if cur["cpu_us"] < prev["cpu_us"]:
            raise ValueError("cpu_us reset between samples")
        if cur["throttled_us"] < prev["throttled_us"]:
            raise ValueError("throttled_us reset between samples")

    first, last = samples[0], samples[-1]
    seconds = last["t"] - first["t"]
    if seconds <= 0:
        raise ValueError("non-positive sample window")

    cpu_us = last["cpu_us"] - first["cpu_us"]
    throttled_us = last["throttled_us"] - first["throttled_us"]
    # 1e6 usec of CPU over 1s wall time => 100% of one core.
    cpu_pct = (cpu_us / (seconds * 1_000_000.0)) * 100.0

    rss_vals = [s["rss"] / _MIB for s in samples]
    anon_vals = [s["anon"] / _MIB for s in samples]
    current_vals = [s["current"] / _MIB for s in samples]

    return {
        "cpu_pct": cpu_pct,
        "rss_mib": statistics.median(rss_vals),
        "peak_rss_mib": max(rss_vals),
        "anon_mib": statistics.median(anon_vals),
        "current_mib": statistics.median(current_vals),
        "seconds": seconds,
        "throttled_ms": throttled_us / 1000.0,
    }


def _split_sections(text: str) -> dict[str, str]:
    sections: dict[str, str] = {}
    name: str | None = None
    buf: list[str] = []
    for line in text.splitlines():
        if line.startswith("---") and line.endswith("---") and len(line) > 6:
            if name is not None:
                sections[name] = "\n".join(buf)
            name = line[3:-3]
            buf = []
        else:
            buf.append(line)
    if name is not None:
        sections[name] = "\n".join(buf)
    return sections


def _stat_int(text: str, key: str) -> int:
    for line in text.splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[0] == key:
            return int(parts[1])
    raise ValueError(f"missing {key}")


def _single_int(text: str, label: str) -> int:
    for line in text.splitlines():
        line = line.strip()
        if line:
            return int(line)
    raise ValueError(f"missing {label}")


def _vm_rss_bytes(status: str) -> int:
    for line in status.splitlines():
        if line.startswith("VmRSS:"):
            parts = line.split()
            # VmRSS: <n> kB
            if len(parts) < 2:
                break
            return int(parts[1]) * 1024
    raise ValueError("missing VmRSS")


def _validate_sample(s: dict) -> None:
    for key in _SAMPLE_KEYS:
        if key not in s:
            raise ValueError(f"missing sample field: {key}")
        val = s[key]
        if isinstance(val, bool) or not isinstance(val, (int, float)):
            raise ValueError(f"sample field {key} must be a number")
        if key == "t":
            if val < 0:
                raise ValueError("sample field t must be non-negative")
            continue
        if isinstance(val, float) and not val.is_integer():
            raise ValueError(f"sample field {key} must be an integer count")
        if int(val) < 0:
            raise ValueError(f"sample field {key} must be non-negative")
