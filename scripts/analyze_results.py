"""Analyze Go L7 HTTP benchmark CSVs and generate summary JSON + 2x2 figure."""

from __future__ import annotations

import csv
import json
import re
from pathlib import Path
from typing import Any

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np

UNIT_MS = 20.0
UNIT_NS = int(UNIT_MS * 1e6)

SCENARIO_POLICIES: dict[str, list[tuple[str, str]]] = {
    "skew5x": [
        ("uniform", "Uniform P2C"),
        ("peakewma", "Peak EWMA"),
        ("bgp2c_ducb_regB", "BG-P2C (RegB D-UCB)"),
        ("bgp2c_swucb_regB", "BG-P2C (RegB SW-UCB)"),
        ("bgp2c_ducb_regA", "BG-P2C (RegA D-UCB)"),
    ],
    "skew10x": [
        ("uniform", "Uniform P2C"),
        ("peakewma", "Peak EWMA"),
        ("bgp2c_ducb_regB", "BG-P2C (RegB D-UCB)"),
    ],
    "nonstationary": [
        ("uniform", "Uniform P2C"),
        ("peakewma", "Peak EWMA"),
        ("bgp2c_dpoint_regB", "BG-P2C (D-Point)"),
        ("bgp2c_ducb_regB", "BG-P2C (D-UCB)"),
        ("bgp2c_swucb_regB", "BG-P2C (SW-UCB)"),
    ],
    "pareto15": [
        ("uniform", "Uniform P2C"),
        ("peakewma", "Peak EWMA"),
        ("bgp2c_ducb_regB", "BG-P2C (RegB D-UCB)"),
        ("bgp2c_swucb_regB", "BG-P2C (RegB SW-UCB)"),
    ],
    "mixed": [
        ("uniform", "Uniform P2C"),
        ("peakewma", "Peak EWMA"),
        ("bgp2c_ducb_global", "BG-P2C (Global)"),
        ("bgp2c_ducb_route", "BG-P2C (Route D-UCB)"),
        ("bgp2c_swucb_route", "BG-P2C (Route SW-UCB)"),
    ],
}

WARMUPS = {
    "skew5x": 1000,
    "skew10x": 1000,
    "nonstationary": 600,
    "pareto15": 1000,
    "mixed": 1000,
}


def _parse_txt_metrics(txt_path: Path) -> tuple[float, float]:
    if not txt_path.exists():
        return 0.0, 0.0
    txt = txt_path.read_text(encoding="utf-8", errors="ignore")
    jit_match = re.search(r"pacer_jitter_ms\s+p50=[\d.]+\s+p99=([\d.]+)", txt)
    reuse_match = re.search(r"proxy_conn_reuse=([\d.]+)%", txt)
    jit = float(jit_match.group(1)) if jit_match else 0.0
    reuse = float(reuse_match.group(1)) if reuse_match else 0.0
    return jit, reuse


def _compute_rec_time_units(
    sched_ns: np.ndarray,
    backends: np.ndarray,
    t_rec_units: float = 850.0,
    target_share: float = 0.24,
    window_jobs: int = 300,
) -> float:
    t_rec_ns = int(t_rec_units * UNIT_NS)
    mask = sched_ns >= t_rec_ns
    post_t = sched_ns[mask]
    post_b = backends[mask]
    if len(post_t) == 0:
        return 0.0
    if len(post_t) < window_jobs:
        return float(post_t[-1] - t_rec_ns) / UNIT_NS
    is_rec = np.isin(post_b, (0, 1, 2)).astype(np.float64)
    csum = np.concatenate(([0.0], np.cumsum(is_rec)))
    roll = (csum[window_jobs:] - csum[:-window_jobs]) / float(window_jobs)
    hits = np.flatnonzero(roll >= target_share)
    if len(hits) == 0:
        return float(post_t[-1] - t_rec_ns) / UNIT_NS
    idx = int(hits[0])
    return float(post_t[idx + window_jobs // 2] - t_rec_ns) / UNIT_NS


def _analyze_seed(scenario: str, csv_path: Path, txt_path: Path) -> dict[str, Any]:
    warmup = WARMUPS[scenario]
    sched_list: list[int] = []
    done_list: list[int] = []
    be_list: list[int] = []
    status_list: list[int] = []
    route_list: list[str] = []

    with csv_path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            sched_list.append(int(row["scheduled_ns"]))
            done_list.append(int(row["done_ns"]))
            be_list.append(int(row["backend_id"]))
            status_list.append(int(row["status"]))
            route_list.append(row["route"])

    sched = np.asarray(sched_list[warmup:], dtype=np.int64)
    done = np.asarray(done_list[warmup:], dtype=np.int64)
    be = np.asarray(be_list[warmup:], dtype=np.int64)
    st = np.asarray(status_list[warmup:], dtype=np.int64)
    routes = np.asarray(route_list[warmup:])

    ok_mask = st == 200
    to_count = int(np.sum(st == 504))
    err_count = int(np.sum((st != 200) & (st != 504)))
    ok_count = int(np.sum(ok_mask))

    soj_units = (done[ok_mask] - sched[ok_mask]).astype(np.float64) / float(UNIT_NS)
    mean_u = float(np.mean(soj_units)) if ok_count > 0 else 0.0
    p95_u = float(np.percentile(soj_units, 95)) if ok_count > 0 else 0.0
    p99_u = float(np.percentile(soj_units, 99)) if ok_count > 0 else 0.0
    slow_share = float(np.mean((be >= 0) & (be < 3)))
    jit_p99, reuse_pct = _parse_txt_metrics(txt_path)

    out: dict[str, Any] = {
        "mean_units": mean_u,
        "p95_units": p95_u,
        "p99_units": p99_u,
        "slow_share": slow_share,
        "ok": ok_count,
        "timeouts": to_count,
        "errors": err_count,
        "jitter_p99_ms": jit_p99,
        "reuse_pct": reuse_pct,
    }
    if scenario == "nonstationary":
        full_sched = np.asarray(sched_list, dtype=np.int64)
        full_be = np.asarray(be_list, dtype=np.int64)
        out["rec_time_units"] = _compute_rec_time_units(full_sched, full_be)
    if scenario == "mixed":
        for route_name in ("/fast", "/heavy"):
            rmask = ok_mask & (routes == route_name)
            r_soj = (done[rmask] - sched[rmask]).astype(np.float64) / float(UNIT_NS)
            key = route_name.lstrip("/")
            out[f"{key}_mean_units"] = float(np.mean(r_soj)) if len(r_soj) > 0 else 0.0
            out[f"{key}_p99_units"] = float(np.percentile(r_soj, 99)) if len(r_soj) > 0 else 0.0
    return out


def _agg(rows: list[dict[str, Any]], key: str) -> dict[str, float]:
    vals = np.asarray([float(r[key]) for r in rows], dtype=np.float64)
    return {
        "mean": float(np.mean(vals)),
        "std": float(np.std(vals, ddof=1)) if len(vals) > 1 else 0.0,
        "median": float(np.median(vals)),
        "min": float(np.min(vals)),
        "max": float(np.max(vals)),
    }


def analyze_all(bench_dir: Path) -> dict[str, Any]:
    summary: dict[str, Any] = {}
    for scenario, policies in SCENARIO_POLICIES.items():
        scen_rows: list[dict[str, Any]] = []
        for key, display in policies:
            csv_files = sorted(bench_dir.glob(f"{scenario}_{key}_seed*.csv"))
            if not csv_files:
                continue
            seed_metrics = []
            for csv_p in csv_files:
                txt_p = csv_p.with_suffix(".txt")
                seed_metrics.append(_analyze_seed(scenario, csv_p, txt_p))

            entry: dict[str, Any] = {
                "key": key,
                "name": display,
                "seeds": len(seed_metrics),
                "mean_units": _agg(seed_metrics, "mean_units"),
                "p95_units": _agg(seed_metrics, "p95_units"),
                "p99_units": _agg(seed_metrics, "p99_units"),
                "slow_share": _agg(seed_metrics, "slow_share"),
                "jitter_p99_ms": _agg(seed_metrics, "jitter_p99_ms"),
                "reuse_pct": _agg(seed_metrics, "reuse_pct"),
                "timeouts_total": sum(m["timeouts"] for m in seed_metrics),
                "errors_total": sum(m["errors"] for m in seed_metrics),
            }
            if scenario == "nonstationary":
                entry["rec_time_units"] = _agg(seed_metrics, "rec_time_units")
            if scenario == "mixed":
                entry["fast_mean_units"] = _agg(seed_metrics, "fast_mean_units")
                entry["fast_p99_units"] = _agg(seed_metrics, "fast_p99_units")
                entry["heavy_mean_units"] = _agg(seed_metrics, "heavy_mean_units")
                entry["heavy_p99_units"] = _agg(seed_metrics, "heavy_p99_units")
            scen_rows.append(entry)
        summary[scenario] = scen_rows
    return summary


def _by_key(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {r["key"]: r for r in rows}


def make_figure(summary: dict[str, Any], out_png: Path) -> None:
    fig, ((ax1, ax2), (ax3, ax4)) = plt.subplots(2, 2, figsize=(12.0, 8.6))

    # (a) 5x vs 10x skew p99
    s5 = _by_key(summary["skew5x"])
    s10 = _by_key(summary["skew10x"])
    keys_a = [("uniform", "Uniform\nP2C"), ("peakewma", "Peak\nEWMA"), ("bgp2c_ducb_regB", "BG-P2C\n(RegB D-UCB)")]
    x = np.arange(len(keys_a))
    w = 0.36
    ax1.bar(x - w / 2, [s5[k]["p99_units"]["mean"] for k, _ in keys_a], w,
            yerr=[s5[k]["p99_units"]["std"] for k, _ in keys_a], label="5x Skew", color="#4c72b0", capsize=3)
    ax1.bar(x + w / 2, [s10[k]["p99_units"]["mean"] for k, _ in keys_a], w,
            yerr=[s10[k]["p99_units"]["std"] for k, _ in keys_a], label="10x Skew", color="#dd8452", capsize=3)
    ax1.set_yscale("log")
    ax1.set_title("(a) L7 HTTP Static Skew: p99 Sojourn (log units)")
    ax1.set_ylabel("p99 Sojourn (1 unit = 20 ms)")
    ax1.set_xticks(x)
    ax1.set_xticklabels([lbl for _, lbl in keys_a])
    ax1.grid(True, axis="y", alpha=0.3)
    ax1.legend()

    # (b) Non-Stationary p99 vs RecTime
    ns = summary["nonstationary"]
    x_b = np.arange(len(ns))
    ax2_twin = ax2.twinx()
    b1 = ax2.bar(x_b - 0.18, [r["p99_units"]["mean"] for r in ns], 0.35, label="p99 Sojourn", color="#4c72b0")
    b2 = ax2_twin.bar(x_b + 0.18, [r["rec_time_units"]["mean"] for r in ns], 0.35, label="RecTime", color="#55a868")
    ax2.set_ylim(0, 40)
    ax2_twin.set_ylim(0, 360)
    ax2.set_title("(b) Non-Stationary Shifts: p99 vs. Recovery Time")
    ax2.set_ylabel("p99 Sojourn (units)", color="#4c72b0")
    ax2_twin.set_ylabel("Recovery Time (units)", color="#55a868")
    ax2.set_xticks(x_b)
    ax2.set_xticklabels([r["name"].replace("BG-P2C ", "BG\n") for r in ns], fontsize=7.8)
    ax2.grid(True, axis="y", alpha=0.3)
    ax2.legend([b1, b2], ["p99 Sojourn", "Recovery Time"], loc="upper left", framealpha=0.92, fontsize=8)

    # (c) Pareto alpha=1.5 p99
    par = summary["pareto15"]
    x_c = np.arange(len(par))
    meds = np.asarray([r["p99_units"]["median"] for r in par], dtype=np.float64)
    mins = np.asarray([r["p99_units"]["min"] for r in par], dtype=np.float64)
    maxs = np.asarray([r["p99_units"]["max"] for r in par], dtype=np.float64)
    ax3.bar(x_c, meds, yerr=[meds - mins, maxs - meds],
            color=["#d62728", "#ff7f0e", "#2ca02c", "#17becf"], capsize=3)
    ax3.set_yscale("log")
    ax3.set_title("(c) Heavy-Tailed Pareto ($\\alpha=1.5$): Median p99 (min–max)")
    ax3.set_ylabel("Median p99 Sojourn (units, log)")
    ax3.set_xticks(x_c)
    ax3.set_xticklabels([r["name"].replace(" (RegB ", "\n(") for r in par], fontsize=8)
    ax3.grid(True, axis="y", alpha=0.3)

    # (d) Mixed Endpoint Costs (/fast vs /heavy p99)
    mix = summary["mixed"]
    x_d = np.arange(len(mix))
    ax4.bar(x_d - w / 2, [r["fast_p99_units"]["mean"] for r in mix], w, label="/fast (Exp 0.5)", color="#4c72b0")
    ax4.bar(x_d + w / 2, [r["heavy_p99_units"]["mean"] for r in mix], w, label="/heavy (Exp 3.0)", color="#c44e52")
    ax4.set_title("(d) Mixed Routes (80% /fast, 20% /heavy): p99")
    ax4.set_ylabel("p99 Sojourn (units)")
    ax4.set_xticks(x_d)
    ax4.set_xticklabels([r["name"].replace("BG-P2C ", "BG\n") for r in mix], fontsize=7.8)
    ax4.grid(True, axis="y", alpha=0.3)
    ax4.legend()

    fig.tight_layout()
    out_png.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_png, dpi=200)
    plt.close(fig)


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    bench_dir = root / "results" / "bench"
    summary = analyze_all(bench_dir)

    out_json = root / "docs" / "benchmark_summary.json"
    out_json.parent.mkdir(parents=True, exist_ok=True)
    out_json.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    out_png = root / "docs" / "l7_benchmark_summary.png"
    make_figure(summary, out_png)

    for scen, rows in summary.items():
        print(f"\n=== {scen} ===")
        for r in rows:
            extra = ""
            if scen == "nonstationary":
                extra = f" rec={r['rec_time_units']['mean']:.1f}+-{r['rec_time_units']['std']:.1f}"
            elif scen == "mixed":
                extra = (
                    f" fast_p99={r['fast_p99_units']['mean']:.2f}"
                    f" heavy_p99={r['heavy_p99_units']['mean']:.2f}"
                )
            print(
                f"{r['name']:24s} seeds={r['seeds']} "
                f"mean={r['mean_units']['mean']:.2f}+-{r['mean_units']['std']:.2f} "
                f"p95={r['p95_units']['mean']:.2f} "
                f"p99={r['p99_units']['mean']:.2f}+-{r['p99_units']['std']:.2f} "
                f"slow={r['slow_share']['mean']:.3f} "
                f"jit99={r['jitter_p99_ms']['mean']:.2f}ms "
                f"reuse={r['reuse_pct']['mean']:.2f}% "
                f"to={r['timeouts_total']} err={r['errors_total']}{extra}"
            )
    print(f"\nWrote {out_json} and {out_png}")


if __name__ == "__main__":
    main()
