"""How long does each step of the partitioning chain take per row?

NEXMark bid, 900,000 rows, key auction, 16 targets, one thread.
The steps are the ones in woolmilk.routing.Router.partition.
5 rounds, in each round every batch size runs 5 times over all rows (median).
Bars show the median of the rounds, the whisker the smallest and largest round.
The label gives the total time and the resulting throughput in MB/s.
Run from anywhere: python playground/figures/chain_steps.py
With --plot it draws the figure again from the CSV without measuring.
"""
import gc
import statistics
import sys
import time
from pathlib import Path

import matplotlib.pyplot as plt
import pyarrow.compute as pc
import pyarrow.parquet as pq
from matplotlib import patheffects

from woolmilk.routing import by_hash

DATA = Path(__file__).resolve().parents[2] / "data"
OUT = DATA / "figures"
ROWS = 900_000
SIZES = [1_000, 10_000, 100_000]
TARGETS = list(range(16))
ROUNDS = 5
REPEATS = 5
STEPS = ["Hash und Ziel", "sort_indices", "take", "Schneiden"]
STYLE = [dict(color="#6f9fd0"), dict(color="#dbe5f0", hatch="////"), dict(color="#1f3a5f"), dict(color="#c8c8c8")]
HALO = [patheffects.withStroke(linewidth=3.5, foreground="white")]
plt.rcParams.update({"font.family": "Arial", "hatch.color": "#6f9fd0", "hatch.linewidth": 0.8})


def partition(batch):
    t0 = time.perf_counter()
    chosen = by_hash(batch.column("auction"), TARGETS)
    t1 = time.perf_counter()
    order = pc.sort_indices(chosen)
    t2 = time.perf_counter()
    ordered = batch.take(order)
    t3 = time.perf_counter()
    runs = pc.run_end_encode(chosen.take(order))
    parts, start = [], 0
    for index, end in zip(runs.values.to_pylist(), runs.run_ends.to_pylist()):
        parts.append((TARGETS[index], ordered.slice(start, end - start)))
        start = end
    t4 = time.perf_counter()
    assert sum(part.num_rows for _, part in parts) == batch.num_rows
    return [t1 - t0, t2 - t1, t3 - t2, t4 - t3]


def measure(table):
    batches = {size: table.to_batches(max_chunksize=size) for size in SIZES}
    for size in SIZES:
        list(map(partition, batches[size]))
    result = []
    gc.disable()
    for round in range(ROUNDS):
        for size in SIZES:
            passes = [[sum(step) for step in zip(*map(partition, batches[size]))] for _ in range(REPEATS)]
            result.append((round, size, [statistics.median(p[i] for p in passes) * 1e9 / ROWS for i in range(len(STEPS))]))
    gc.enable()
    return result


def load():
    rows = [line.split(",") for line in (OUT / "chain_steps.csv").read_text().splitlines()[1:]]
    keys = dict.fromkeys((int(r), int(s)) for r, s, _, _ in rows)
    return [(r, s, [float(v) for rr, ss, _, v in rows if (int(rr), int(ss)) == (r, s)]) for r, s in keys]


def de(value):
    return f"{value:,.0f}".replace(",", ".")


def draw(result, row_bytes):
    figure, axis = plt.subplots(figsize=(6.3, 2.3))
    for row, size in enumerate(SIZES):
        rounds = [times for _, s, times in result if s == size]
        medians = [statistics.median(times[i] for times in rounds) for i in range(len(STEPS))]
        totals = [sum(times) for times in rounds]
        left = 0
        for step, value, style in zip(STEPS, medians, STYLE):
            axis.barh(row, value, left=left, edgecolor="white", linewidth=1.5, label=step if row == 0 else None, **style)
            if value > 30:
                axis.text(left + value / 2, row, de(value), ha="center", va="center", fontsize=8, color="white" if step == "take" else "black")
            left += value
        bars = axis.errorbar(left, row, xerr=[[left - min(totals)], [max(totals) - left]], color="black", capsize=3, linewidth=1)
        for line in [*bars.lines[1], *bars.lines[2]]:
            line.set_path_effects(HALO)
        axis.text(max(totals) + 8, row, f"{de(left)} ns ({de(row_bytes / left * 1000)} MB/s)", va="center", fontsize=8)
    axis.set_yticks(range(len(SIZES)), [f"{de(size)} Zeilen" for size in SIZES])
    axis.invert_yaxis()
    axis.set_xlabel("ns pro Zeile (NEXMark bid, Schlüssel auction, 16 Ziele)")
    axis.legend(ncols=4, loc="lower left", bbox_to_anchor=(0, 1), frameon=False, fontsize=8)
    axis.spines[["top", "right"]].set_visible(False)
    figure.tight_layout()
    for suffix in ["png", "svg"]:
        figure.savefig(OUT / f"chain_steps.{suffix}", dpi=200)


def main():
    OUT.mkdir(exist_ok=True)
    table = pq.read_table(DATA / "nexmark_bid.parquet").slice(0, ROWS).combine_chunks()
    result = load() if "--plot" in sys.argv else measure(table)
    lines = ["round,rows_per_batch,step,ns_per_row"] + [f"{r},{size},{step},{value:.2f}" for r, size, times in result for step, value in zip(STEPS, times)]
    (OUT / "chain_steps.csv").write_text("\n".join(lines) + "\n")
    for size in SIZES:
        totals = [sum(times) for _, s, times in result if s == size]
        print(f"{size:>8} rows: total {statistics.median(totals):.1f} ns/row, rounds {min(totals):.1f} to {max(totals):.1f}")
    draw(result, table.nbytes / ROWS)


main()
