"""Aggregate per-seat pong telemetry into a flat summary dict."""

from __future__ import annotations

import math
from typing import Any


def _validate_samples(samples: list[float], label: str) -> None:
    for i, value in enumerate(samples):
        if not math.isfinite(value) or value < 0:
            raise ValueError(
                f"{label}[{i}] must be finite and nonnegative, got {value!r}"
            )


def _nearest_rank(sorted_samples: list[float], pct: float) -> float | None:
    """Nearest-rank percentile on a pre-sorted nonempty list; None if empty."""
    n = len(sorted_samples)
    if n == 0:
        return None
    rank = math.ceil(n * pct / 100.0)
    index = min(n - 1, max(0, rank - 1))
    return sorted_samples[index]


def summarize(players: list[dict[str, Any]], seconds: float) -> dict[str, Any]:
    """Summarize per-seat pong metrics over a positive duration in seconds."""
    if not players:
        raise ValueError("players must be nonempty")
    if not math.isfinite(seconds) or seconds <= 0:
        raise ValueError(f"seconds must be positive and finite, got {seconds!r}")

    sent = 0
    acked = 0
    reject = 0
    closed = 0
    reopened = 0
    live = 0
    all_lat: list[float] = []
    all_gaps: list[float] = []
    input_hz: list[float] = []
    state_hz: list[float] = []

    for seat, player in enumerate(players):
        seat_sent = int(player["sent"])
        lat = list(player["lat"])
        gaps = list(player["gaps"])
        states = int(player["states"])
        seat_reject = int(player["reject"])
        seat_closed = int(player["closed"])
        opened = int(player["opened"])

        _validate_samples(lat, f"players[{seat}].lat")
        _validate_samples(gaps, f"players[{seat}].gaps")

        sent += seat_sent
        acked += len(lat)
        reject += seat_reject
        closed += seat_closed
        reopened += max(0, opened - 1)
        if player["live"]:
            live += 1
        all_lat.extend(lat)
        all_gaps.extend(gaps)
        input_hz.append(seat_sent / seconds)
        state_hz.append(states / seconds)

    lat_sorted = sorted(all_lat)
    gaps_sorted = sorted(all_gaps)

    return {
        "players": len(players),
        "sent": sent,
        "acked": acked,
        "ack_pct": (100.0 * acked / sent) if sent else None,
        "input_hz": input_hz,
        "state_hz": state_hz,
        "reject": reject,
        "closed": closed,
        "reopened": reopened,
        "live": live,
        "ack50": _nearest_rank(lat_sorted, 50),
        "ack95": _nearest_rank(lat_sorted, 95),
        "ack99": _nearest_rank(lat_sorted, 99),
        "ackmax": lat_sorted[-1] if lat_sorted else None,
        "gap50": _nearest_rank(gaps_sorted, 50),
        "gap95": _nearest_rank(gaps_sorted, 95),
        "gap99": _nearest_rank(gaps_sorted, 99),
        "gapmax": gaps_sorted[-1] if gaps_sorted else None,
    }


def _player(
    *,
    sent: int = 0,
    lat: list[float] | None = None,
    gaps: list[float] | None = None,
    states: int = 0,
    reject: int = 0,
    closed: int = 0,
    opened: int = 1,
    live: bool = True,
    transport: str = "ws",
) -> dict[str, Any]:
    return {
        "sent": sent,
        "lat": [] if lat is None else lat,
        "gaps": [] if gaps is None else gaps,
        "states": states,
        "reject": reject,
        "closed": closed,
        "opened": opened,
        "live": live,
        "transport": transport,
    }


def _assert_equal(actual: Any, expected: Any, label: str) -> None:
    if actual != expected:
        raise AssertionError(f"{label}: {actual!r} != {expected!r}")


def _run_self_tests() -> None:
    # Empty latency/gaps -> None percentiles; rates and sums still computed.
    empty = summarize([_player(sent=10, states=20, live=False, opened=0)], 2.0)
    _assert_equal(empty["players"], 1, "players")
    _assert_equal(empty["sent"], 10, "sent")
    _assert_equal(empty["acked"], 0, "acked")
    _assert_equal(empty["ack_pct"], 0.0, "ack_pct zero acks")
    _assert_equal(empty["input_hz"], [5.0], "input_hz")
    _assert_equal(empty["state_hz"], [10.0], "state_hz")
    _assert_equal(empty["reject"], 0, "reject")
    _assert_equal(empty["closed"], 0, "closed")
    _assert_equal(empty["reopened"], 0, "reopened opened=0")
    _assert_equal(empty["live"], 0, "live")
    for key in (
        "ack50",
        "ack95",
        "ack99",
        "ackmax",
        "gap50",
        "gap95",
        "gap99",
        "gapmax",
    ):
        _assert_equal(empty[key], None, key)

    # Nearest-rank on known series; multi-seat pooling and reopen accounting.
    # lat ranks for n=4: p50->2nd, p95->4th, p99->4th
    # gaps ranks for n=5: p50->3rd, p95->5th, p99->5th
    a = _player(
        sent=4,
        lat=[10.0, 20.0, 30.0, 40.0],
        gaps=[1.0, 2.0, 3.0],
        states=6,
        reject=1,
        closed=2,
        opened=3,
        live=True,
        transport="ws",
    )
    b = _player(
        sent=0,
        lat=[],
        gaps=[4.0, 5.0],
        states=4,
        reject=2,
        closed=1,
        opened=1,
        live=True,
        transport="wt",
    )
    out = summarize([a, b], 2.0)
    _assert_equal(out["players"], 2, "multi players")
    _assert_equal(out["sent"], 4, "multi sent")
    _assert_equal(out["acked"], 4, "multi acked")
    _assert_equal(out["ack_pct"], 100.0, "ack_pct")
    _assert_equal(out["input_hz"], [2.0, 0.0], "multi input_hz")
    _assert_equal(out["state_hz"], [3.0, 2.0], "multi state_hz")
    _assert_equal(out["reject"], 3, "multi reject")
    _assert_equal(out["closed"], 3, "multi closed")
    _assert_equal(out["reopened"], 2, "reopened max(0,opened-1)")
    _assert_equal(out["live"], 2, "multi live")
    _assert_equal(out["ack50"], 20.0, "ack50")
    _assert_equal(out["ack95"], 40.0, "ack95")
    _assert_equal(out["ack99"], 40.0, "ack99")
    _assert_equal(out["ackmax"], 40.0, "ackmax")
    _assert_equal(out["gap50"], 3.0, "gap50")
    _assert_equal(out["gap95"], 5.0, "gap95")
    _assert_equal(out["gap99"], 5.0, "gap99")
    _assert_equal(out["gapmax"], 5.0, "gapmax")

    # sent=0 with no acks -> ack_pct None
    none_pct = summarize([_player(sent=0)], 1.0)
    _assert_equal(none_pct["ack_pct"], None, "ack_pct when sent=0")

    # Validation: seconds, empty players, bad samples
    for bad_seconds in (0, -1, float("nan"), float("inf")):
        try:
            summarize([_player()], bad_seconds)
        except ValueError:
            pass
        else:
            raise AssertionError(f"expected ValueError for seconds={bad_seconds!r}")

    try:
        summarize([], 1.0)
    except ValueError:
        pass
    else:
        raise AssertionError("expected ValueError for empty players")

    for bad in (float("nan"), float("-inf"), -0.1):
        try:
            summarize([_player(lat=[bad])], 1.0)
        except ValueError:
            pass
        else:
            raise AssertionError(f"expected ValueError for lat sample {bad!r}")
        try:
            summarize([_player(gaps=[1.0, bad])], 1.0)
        except ValueError:
            pass
        else:
            raise AssertionError(f"expected ValueError for gap sample {bad!r}")

    print("pong_metrics self-tests passed")


if __name__ == "__main__":
    _run_self_tests()
