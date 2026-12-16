#!/usr/bin/env python3
"""Offline self-contained Russian HTML viewer for Tele-Pong benchmark JSONL."""

from __future__ import annotations

import html
import json
import math
import statistics
import sys
from collections import defaultdict
from pathlib import Path

MODES = {
    "wt": "WebTransport напрямую",
    "ws": "WebSocket через Gateway",
    "direct-ws": "WebSocket напрямую (контроль)",
}
ORDER = ("wt", "ws", "direct-ws")
FLAT = ("ack50", "ack95", "ack99", "gap99", "input_hz", "state_hz", "sent", "acked")
RES = ("cpu_pct", "rss_mib")
LAT = ("ack50", "ack95", "ack99", "gap99")
LAT_LAB = {
    "ack50": "Ввод · p50",
    "ack95": "Ввод · p95",
    "ack99": "Ввод · p99",
    "gap99": "Снимки · p99",
}


def _num(v: object, label: str) -> float:
    if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v):
        raise ValueError(f"{label} must be a finite number, got {v!r}")
    return float(v)


def _esc(s: str) -> str:
    return html.escape(s, quote=True)


def _fmt(v: float, d: int = 2) -> str:
    if abs(v - round(v)) < 1e-9 and abs(v) < 1e12:
        return str(int(round(v)))
    return f"{v:.{d}f}"


def _parse(path: Path) -> dict[int, dict[str, list[dict]]]:
    by_n: dict[int, dict[str, list[dict]]] = defaultdict(lambda: defaultdict(list))
    with path.open(encoding="utf-8") as f:
        for i, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue
            row = json.loads(line)
            mode = row.get("mode")
            if mode not in MODES:
                raise ValueError(f"line {i}: unknown mode {mode!r}")
            n, rep = int(_num(row["n"], f"line {i} n")), int(row["rep"])
            trial: dict = {"rep": rep, "mode": mode, "n": n}
            for k in FLAT:
                trial[k] = _num(row[k], f"line {i} {k}")
            for side in ("arena", "gateway"):
                block = row[side]
                trial[side] = {k: _num(block[k], f"line {i} {side}.{k}") for k in RES}
            by_n[n][mode].append(trial)
    if not by_n:
        raise ValueError("no runs in input")
    for modes in by_n.values():
        for trials in modes.values():
            trials.sort(key=lambda t: t["rep"])
    return dict(sorted(by_n.items()))


def _agg(trials: list[dict]) -> dict[str, float]:
    med = statistics.median
    out = {k: float(med([t[k] for t in trials])) for k in FLAT}
    for side in ("arena", "gateway"):
        for k in RES:
            out[f"{side}_{k}"] = float(med([t[side][k] for t in trials]))
    out["cpu_tot"] = float(
        med([t["arena"]["cpu_pct"] + t["gateway"]["cpu_pct"] for t in trials])
    )
    out["rss_tot"] = float(
        med([t["arena"]["rss_mib"] + t["gateway"]["rss_mib"] for t in trials])
    )
    return out


def _bar(
    lab: str, value: float, vmax: float, a: float | None = None, g: float | None = None
) -> str:
    if a is None:
        pct = 0.0 if vmax <= 0 else max(0.0, min(100.0, 100.0 * value / vmax))
        track = f'<i class="bar" style="width:{pct:.2f}%"></i>'
        num = _fmt(value)
    else:
        pa = 0.0 if vmax <= 0 else 100.0 * a / vmax
        pg = 0.0 if vmax <= 0 else 100.0 * (g or 0.0) / vmax
        track = (
            f'<i class="bar arena" style="width:{pa:.2f}%"></i>'
            f'<i class="bar gw" style="width:{pg:.2f}%"></i>'
        )
        num = f"A {_fmt(a)} · G {_fmt(g or 0.0)}"
    return (
        f'<div class="row"><span class="lab">{_esc(lab)}</span>'
        f'<div class="track">{track}</div>'
        f'<span class="num">{_esc(num)}</span></div>'
    )


def _section(n: int, modes: dict[str, list[dict]], default: bool) -> str:
    present = [m for m in ORDER if m in modes]
    aggs = {m: _agg(modes[m]) for m in present}
    cpu_m = (
        max(
            (
                max(
                    aggs[m]["cpu_tot"],
                    aggs[m]["arena_cpu_pct"] + aggs[m]["gateway_cpu_pct"],
                )
                for m in present
            ),
            default=0.0,
        )
        or 1.0
    )
    rss_m = (
        max(
            (
                max(
                    aggs[m]["rss_tot"],
                    aggs[m]["arena_rss_mib"] + aggs[m]["gateway_rss_mib"],
                )
                for m in present
            ),
            default=0.0,
        )
        or 1.0
    )
    lat_m = max((aggs[m][k] for m in present for k in LAT), default=0.0) or 1.0
    hid = " hidden" if not default else ""
    parts = [
        f'<section class="dash" id="n{_esc(str(n))}"{hid}>',
        f"<h2>{n * 2} игроков</h2>",
        '<p class="hint">Каждое число — медиана нескольких прогонов. Итоги по CPU и RSS рассчитаны после сложения показателей двух процессов в каждом прогоне.</p>',
    ]
    for m in present:
        a = aggs[m]
        parts += [
            f"<article><h3>{_esc(MODES[m])}</h3>",
            '<p class="meta"><b class="a">A</b> Arena &nbsp; <b class="g">G</b> Gateway</p>',
            _bar(
                f"CPU {_fmt(a['cpu_tot'])}%",
                a["cpu_tot"],
                cpu_m,
                a["arena_cpu_pct"],
                a["gateway_cpu_pct"],
            ),
            _bar(
                f"RSS {_fmt(a['rss_tot'])} МиБ",
                a["rss_tot"],
                rss_m,
                a["arena_rss_mib"],
                a["gateway_rss_mib"],
            ),
            '<p class="meta">Ввод до подтверждения обработки и интервал между снимками, мс</p>',
            *(_bar(LAT_LAB[k], a[k], lat_m) for k in LAT),
            (
                f'<p class="meta">Команд {_esc(_fmt(a["input_hz"]))} Гц · '
                f"Снимков {_esc(_fmt(a['state_hz']))} Гц · "
                f"Отправлено {_esc(_fmt(a['sent']))} · Подтверждено {_esc(_fmt(a['acked']))}</p></article>"
            ),
        ]
    heads = (
        "Маршрут",
        "№",
        "p50",
        "p95",
        "p99",
        "Снимки p99",
        "input_hz",
        "state_hz",
        "sent",
        "acked",
        "A CPU %",
        "A МиБ",
        "G CPU %",
        "G МиБ",
    )
    parts += [
        '<h3>Отдельные прогоны</h3><div class="tbl"><table><thead><tr>',
        "".join(f"<th>{_esc(h)}</th>" for h in heads),
        "</tr></thead><tbody>",
    ]
    for m in present:
        for t in modes[m]:
            cells = [
                MODES[m],
                str(t["rep"]),
                *(_fmt(t[k]) for k in FLAT),
                _fmt(t["arena"]["cpu_pct"]),
                _fmt(t["arena"]["rss_mib"]),
                _fmt(t["gateway"]["cpu_pct"]),
                _fmt(t["gateway"]["rss_mib"]),
            ]
            parts.append(
                "<tr>" + "".join(f"<td>{_esc(c)}</td>" for c in cells) + "</tr>"
            )
    parts.append("</tbody></table></div></section>")
    return "\n".join(parts)


def render(by_n: dict[int, dict[str, list[dict]]]) -> str:
    ns, default_n = list(by_n), list(by_n)[-1]
    opts = "".join(
        f'<option value="n{_esc(str(n))}"{" selected" if n == default_n else ""}>{_esc(str(n))}</option>'
        for n in ns
    )
    css = (
        ":root{--ink:#1a1a1a;--muted:#5a5a5a;--line:#d8d4cc;--bg:#f7f5f0;--arena:#3d5a4c;"
        "--gw:#8a6a3d;--bar:#4a5560}*{box-sizing:border-box}body{margin:0;padding:1.5rem;"
        "background:var(--bg);color:var(--ink);font:16px/1.45 'Iowan Old Style',"
        "'Palatino Linotype',Palatino,'Book Antiqua',Georgia,serif}"
        "h1{font-size:1.75rem;font-weight:600;margin:0 0 .4rem}"
        "h2,h3{font-weight:600;margin:1.2rem 0 .5rem}p{margin:.35rem 0;color:var(--muted)}"
        ".hint,.meta{font-size:.92rem}label{display:block;margin:1rem 0 .8rem}"
        "select{font:inherit;padding:.35rem .5rem}article{margin:1rem 0 1.4rem;"
        "padding-bottom:1rem;border-bottom:1px solid var(--line)}"
        ".row{display:grid;grid-template-columns:9rem 1fr 7.5rem;gap:.5rem;align-items:center;"
        "margin:.28rem 0}.lab{color:var(--muted);font-size:.9rem}"
        ".track{display:flex;height:.7rem;background:#e8e4dc;border-radius:2px;overflow:hidden}"
        ".bar{display:block;height:100%;background:var(--bar)}.bar.arena{background:var(--arena)}"
        ".bar.gw{background:var(--gw)}.num{font-variant-numeric:tabular-nums;font-size:.9rem;"
        "text-align:right}.tbl{overflow:auto}table{border-collapse:collapse;width:100%;"
        "font-size:.85rem}th,td{border:1px solid var(--line);padding:.3rem .45rem;text-align:right;"
        "font-variant-numeric:tabular-nums}th:first-child,td:first-child{text-align:left}"
        "th{background:#e8eff3}body{max-width:1360px;margin:auto;background:#f5f8fb;color:#162938;"
        "font:15px/1.45 system-ui,sans-serif}header{border-bottom:1px solid #c6d2de;padding-bottom:16px}"
        ":root{--arena:#087864;--gw:#bf5c19;--bar:#3165aa;--muted:#4e6071;--line:#ccd8df}"
        ".dash:not([hidden]){display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,385px),1fr));gap:16px}"
        ".dash>h2,.hint,.tbl,.dash>h3{grid-column:1/-1;min-width:0;margin:0}"
        "article{background:white;margin:0;padding:16px;border:1px solid var(--line);border-radius:12px}"
        "article h3{margin:0;font-size:1.04rem}.meta,.hint{font-size:.84rem;line-height:1.5}"
        ".row{grid-template-columns:7.6rem 1fr 7.6rem;gap:.35rem}.num,.lab{font-size:.79rem}"
        ".a{color:var(--arena)}.g{color:var(--gw)}.track{background:#e9edf4}.num{white-space:nowrap}"
        ".tbl{background:#fff;max-width:100%}select{border:1px solid var(--line);background:white;border-radius:6px}"
        "@media(max-width:510px){body{padding:12px}.row{grid-template-columns:1fr 1fr}.track{grid-column:1/-1;grid-row:2}.num{grid-column:2;grid-row:1}}"
    )
    js = (
        "document.getElementById('load').addEventListener('change',e=>{"
        "document.querySelectorAll('.dash').forEach(s=>s.hidden=s.id!==e.target.value)});"
    )
    note = (
        "Chrome на локальном стенде · Физика 60 Гц · Снимки 20 Гц · "
        "WebSocket без TLS · WebTransport с шифрованием"
    )
    scale = "100% CPU соответствует одному ядру. RSS показывает резидентную память. В итог входят Arena и Gateway. Расходы базы и браузеров исключены."
    return (
        '<!DOCTYPE html><html lang="ru"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        f"<title>{_esc('Теле-понг · замеры транспорта')}</title><style>{css}</style></head><body>"
        f"<header><h1>{_esc('Теле-понг · нагрузка на Arena')}</h1><p>{_esc(note)}</p><p>{_esc(scale)}</p></header>"
        f'<label for="load">{_esc("Одновременные матчи")} '
        f'<select id="load" aria-label="{_esc("Число одновременных матчей")}">{opts}</select></label>'
        + "\n".join(_section(n, by_n[n], n == default_n) for n in ns)
        + f"<script>{js}</script></body></html>\n"
    )


def main(argv: list[str] | None = None) -> int:
    args = argv if argv is not None else sys.argv[1:]
    if len(args) != 2:
        print("usage: python3 pong_chart.py runs.jsonl out.html", file=sys.stderr)
        return 2
    Path(args[1]).write_text(render(_parse(Path(args[0]))), encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
