"""Does take get faster per byte when the strings are longer?

One string column, all values of the same length, 4 MB per batch, 64 MB in total,
so the data comes from RAM and not from the cache. 16 random targets, one thread.
5 rounds, in each round every length runs 5 times (median), lengths alternate.
The line shows the median of the rounds, the band the smallest and largest round.
For comparison: a plain copy of 64 MB into memory that is already in use.
Run from anywhere: python playground/figures/string_length.py
With --plot it draws the figure again from the CSV without measuring.
"""
import gc
import statistics
import sys
import time
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
from matplotlib.ticker import FuncFormatter

OUT = Path(__file__).resolve().parents[2] / "data" / "figures"
LENGTHS = [2**i for i in range(15)]
BATCH_BYTES = 4_000_000
TOTAL_BYTES = 64_000_000
TARGETS = 16
ROUNDS = 5
REPEATS = 5
NAVY, LIGHT, GREY, MUTED = "#1f3a5f", "#9dbbd9", "#8c8c8c", "#555555"
rng = np.random.default_rng(1)
plt.rcParams["font.family"] = "Arial"


def strings(count, length):
    offsets = pa.py_buffer(np.arange(count + 1, dtype=np.int32) * length)
    data = pa.py_buffer(np.full(count * length, ord("x"), np.uint8))
    return pa.StringArray.from_buffers(count, offsets, data)


def seconds(work):
    times = []
    for _ in range(REPEATS):
        start = time.perf_counter()
        work()
        times.append(time.perf_counter() - start)
    return statistics.median(times)


def workload(length):
    rows = BATCH_BYTES // (length + 4)
    column = strings(TOTAL_BYTES // (length + 4) // rows * rows, length)
    batches = [column.slice(start, rows) for start in range(0, len(column), rows)]
    order = pc.sort_indices(pa.array(rng.integers(0, TARGETS, rows)))
    return lambda: [batch.take(order) for batch in batches], len(column)


def measure():
    work = {length: workload(length) for length in LENGTHS}
    source, target = np.ones(TOTAL_BYTES, np.uint8), np.zeros(TOTAL_BYTES, np.uint8)
    work["copy"] = (lambda: np.copyto(target, source), TOTAL_BYTES)
    for run, _ in work.values():
        run()
    result = {key: [] for key in work}
    gc.disable()
    for _ in range(ROUNDS):
        for key, (run, values) in work.items():
            result[key].append(seconds(run) * 1e9 / values)
    gc.enable()
    return result


def load():
    result = {}
    for line in (OUT / "string_length.csv").read_text().splitlines()[1:]:
        _, key, value = line.split(",")
        result.setdefault(int(key) if key.isdigit() else key, []).append(float(value))
    return result


def draw(result):
    rates = {length: [length / ns for ns in result[length]] for length in LENGTHS}
    copy = statistics.median(1 / ns for ns in result["copy"])
    figure, axis = plt.subplots(figsize=(6.3, 2.6))
    for start, end, text in [(0.7, 11, "Zeit pro Wert\nfast gleich"), (11, 360, "Zeit pro Wert wächst\nlangsamer als die Länge"), (360, 23000, "Durchsatz flacht ab")]:
        axis.axvspan(start, end, color="#f4f4f4" if start == 11 else "white", zorder=0)
        axis.text((start * end) ** 0.5, 0.06, text, ha="center", va="bottom", fontsize=8, color=MUTED)
    axis.fill_between(LENGTHS, [min(rates[n]) for n in LENGTHS], [max(rates[n]) for n in LENGTHS], color=LIGHT, alpha=0.8, linewidth=0, label=f"kleinste bis größte von {ROUNDS} Runden")
    axis.plot(LENGTHS, [statistics.median(rates[n]) for n in LENGTHS], "o-", color=NAVY, markersize=3.5, linewidth=1.6, label=f"Median aus {ROUNDS} Runden")
    axis.axhline(copy, color=GREY, linestyle="--", linewidth=1)
    axis.text(1, copy * 1.12, f"reines Kopieren im RAM: {copy:.0f} GB/s", fontsize=8, color=MUTED)
    axis.set_xscale("log", base=2)
    axis.set_yscale("log")
    axis.set_xlim(0.7, 23000)
    axis.set_ylim(0.05, copy * 2)
    axis.set_xticks([1, 4, 16, 64, 256, 1024, 4096, 16384], ["1", "4", "16", "64", "256", "1.024", "4.096", "16.384"])
    axis.yaxis.set_major_formatter(FuncFormatter(lambda value, _: f"{value:g}".replace(".", ",")))
    axis.set_xlabel("Länge des Strings in Byte (4 MB pro Batch, 16 Ziele)")
    axis.set_ylabel("Durchsatz von take in GB/s")
    axis.legend(loc="upper left", bbox_to_anchor=(0, 0.88), frameon=False, fontsize=8)
    axis.grid(color="#e8e8e8", linewidth=0.8)
    axis.set_axisbelow(True)
    axis.spines[["top", "right"]].set_visible(False)
    figure.tight_layout()
    for suffix in ["png", "svg"]:
        figure.savefig(OUT / f"string_length.{suffix}", dpi=200)


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    result = load() if "--plot" in sys.argv else measure()
    lines = ["round,length,ns_per_value"] + [f"{r},{key},{ns:.4f}" for key, values in result.items() for r, ns in enumerate(values)]
    (OUT / "string_length.csv").write_text("\n".join(lines) + "\n")
    for key, values in result.items():
        print(f"{key:>6}: {statistics.median(values):9.3f} ns per value or byte, rounds {min(values):.3f} to {max(values):.3f}")
    draw(result)


main()
