"""How long does take need for each column of a NEXMark bid, and does the sum match the whole batch?

900,000 rows in batches of 10,000, key auction, 16 targets, one thread.
The order of the rows comes from the real chain (by_hash and sort_indices).
take runs once per column alone and once on the whole batch.
5 rounds, in each round every variant runs 5 times (median), variants alternate.
Bars show the median of the rounds, the whisker the smallest and largest round.
Run from anywhere: python playground/figures/column_times.py
With --plot it draws the figure again from the CSV without measuring.
"""
import gc
import statistics
import sys
import time
from pathlib import Path

import matplotlib.pyplot as plt
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
from matplotlib import patheffects

from woolmilk.routing import by_hash

DATA = Path(__file__).resolve().parents[2] / "data"
OUT = DATA / "figures"
ROWS = 900_000
SIZE = 10_000
TARGETS = list(range(16))
ROUNDS = 5
REPEATS = 5
WHOLE = "ganzer Batch"
NAVY, LIGHT, GREY = "#1f3a5f", "#9dbbd9", "#8c8c8c"
HALO = [patheffects.withStroke(linewidth=3.5, foreground="white")]
plt.rcParams["font.family"] = "Arial"


def take_seconds(batches, orders):
    start = time.perf_counter()
    for batch, order in zip(batches, orders):
        batch.take(order)
    return time.perf_counter() - start


def measure(table):
    batches = table.to_batches(max_chunksize=SIZE)
    orders = [pc.sort_indices(by_hash(batch.column("auction"), TARGETS)) for batch in batches]
    variants = {name: [batch.select([name]) for batch in batches] for name in table.column_names}
    variants[WHOLE] = batches
    for parts in variants.values():
        take_seconds(parts, orders)
    result = {name: [] for name in variants}
    gc.disable()
    for _ in range(ROUNDS):
        for name, parts in variants.items():
            result[name].append(statistics.median(take_seconds(parts, orders) for _ in range(REPEATS)) * 1e9 / ROWS)
    gc.enable()
    return result


def load():
    result = {}
    for line in (OUT / "column_times.csv").read_text().splitlines()[1:]:
        _, name, _, _, value = line.split(",")
        result.setdefault(name, []).append(float(value))
    return result


def de(value, digits=1):
    return f"{value:.{digits}f}".replace(".", ",")


def whisker(axis, row, values, center):
    bars = axis.errorbar(center, row, xerr=[[center - min(values)], [max(values) - center]], color="black", capsize=3, linewidth=1)
    for line in [*bars.lines[1], *bars.lines[2]]:
        line.set_path_effects(HALO)


def draw(table, result):
    names = table.column_names
    strings = [name for name in names if pa.types.is_string(table.schema.field(name).type)]
    figure, (top, bottom) = plt.subplots(2, 1, figsize=(6.3, 3.5), height_ratios=[7, 2.6])
    for row, name in enumerate(names):
        median = statistics.median(result[name])
        top.barh(row, median, color=NAVY if name in strings else LIGHT, height=0.6)
        whisker(top, row, result[name], median)
        top.text(max(result[name]) + 0.6, row, f"{de(median)} ns", va="center", fontsize=8)
    labels = [f"{name} ({'string' if name in strings else 'int64'}, {table.column(name).nbytes / ROWS:.0f} B)" for name in names]
    top.set_yticks(range(len(names)), labels)
    top.invert_yaxis()
    top.set_xlabel("a) take für jede Spalte allein, ns pro Zeile")
    left = 0
    for name in sorted(names, key=lambda name: name in strings):
        median = statistics.median(result[name])
        color = NAVY if name in strings else LIGHT
        bottom.barh(0, median, left=left, color=color, edgecolor="white", linewidth=1.5)
        if name in strings:
            bottom.text(left + median / 2, 0, f"{name}\n{de(median)}", ha="center", va="center", fontsize=7.5, color="white")
        left += median
    ints = sum(statistics.median(result[name]) for name in names if name not in strings)
    bottom.annotate("4 × int64", (ints / 2, -0.42), xytext=(0, 4), textcoords="offset points", ha="center", fontsize=7.5, color=GREY)
    sums = [sum(result[name][r] for name in names) for r in range(ROUNDS)]
    whisker(bottom, 0, sums, left)
    bottom.text(max(sums) + 1.5, 0, f"{de(left, 0)} ns", va="center", fontsize=8)
    whole = statistics.median(result[WHOLE])
    bottom.barh(1, whole, color=GREY)
    whisker(bottom, 1, result[WHOLE], whole)
    bottom.text(max(result[WHOLE]) + 1.5, 1, f"{de(whole, 0)} ns", va="center", fontsize=8)
    bottom.set_yticks([0, 1], ["Summe der Spalten", "ganzer Batch"])
    bottom.invert_yaxis()
    bottom.set_xlabel("b) Summe aus a) und take für den ganzen Batch, ns pro Zeile")
    for axis in (top, bottom):
        axis.spines[["top", "right"]].set_visible(False)
    figure.tight_layout()
    for suffix in ["png", "svg"]:
        figure.savefig(OUT / f"column_times.{suffix}", dpi=200)


def main():
    OUT.mkdir(exist_ok=True)
    table = pq.read_table(DATA / "nexmark_bid.parquet").slice(0, ROWS).combine_chunks()
    result = load() if "--plot" in sys.argv else measure(table)
    lines = ["round,column,type,bytes_per_value,ns_per_row"]
    for name, values in result.items():
        column = table.column(name) if name != WHOLE else None
        kind = str(column.type) if column else "batch"
        size = (column.nbytes if column else table.nbytes) / ROWS
        lines += [f"{r},{name},{kind},{size:.1f},{value:.2f}" for r, value in enumerate(values)]
        print(f"{name:14}{kind:8}{size:6.1f} B {statistics.median(values):6.1f} ns/row, rounds {min(values):.1f} to {max(values):.1f}")
    (OUT / "column_times.csv").write_text("\n".join(lines) + "\n")
    draw(table, result)


main()
