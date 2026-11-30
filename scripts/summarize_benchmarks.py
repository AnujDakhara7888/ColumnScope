#!/usr/bin/env python3
"""Summarize retained benchmark CSVs and chart matched scalar/batch ratios."""

import argparse
import csv
import math
from collections import defaultdict
from pathlib import Path
from statistics import median


KEYS = ("workload", "mode", "layout", "engine", "planning", "batch_size", "threads")
METRICS = ("runtime_ns", "peak_rss_bytes", "setup_peak_rss_bytes")
SCAN_COUNTS = (
    "projected_columns", "source_columns", "selected_row_groups", "total_row_groups",
    "filter_pushdowns",
)


def summarize(records):
    groups = defaultdict(list)
    for row in records:
        groups[tuple(row[key] for key in KEYS)].append(row)
    if not groups:
        raise ValueError("no measurements")
    for key, rows in sorted(groups.items()):
        if {int(row["trial"]) for row in rows} != set(range(len(rows))):
            raise ValueError(f"missing or duplicate repetitions for {key}")
        result = dict(zip(KEYS, key, strict=True))
        result["samples"] = len(rows)
        for metric in METRICS:
            values = sorted(int(row[metric]) for row in rows)
            if values[0] <= 0:
                raise ValueError(f"nonpositive {metric} for {key}")
            result[f"median_{metric}"] = median(values)
            result[f"p95_{metric}"] = values[math.ceil(0.95 * len(values)) - 1]
        for field in SCAN_COUNTS:
            values = {row.get(field, "") for row in rows}
            if len(values) != 1:
                raise ValueError(f"inconsistent {field} for {key}")
            result[field] = values.pop()
        yield result


def matched_ratios(rows, metric):
    ratios = []
    for number in range(1, 13):
        workload = f"Q{number:02d}"
        values = []
        for mode in ("execution_only", "end_to_end"):
            matching = [row for row in rows if row["mode"] == mode and row["workload"] == workload]
            if len(matching) != 2 or {row["engine"] for row in matching} != {"batch", "scalar"}:
                raise ValueError(f"expected one scalar and batch pair for {workload} {mode}")
            if len({(row["layout"], row["batch_size"], row["threads"]) for row in matching}) != 1:
                raise ValueError(f"unmatched configuration for {workload} {mode}")
            by_engine = {row["engine"]: row[metric] for row in matching}
            values.append(by_engine["scalar"] / by_engine["batch"])
        ratios.append((workload, *values))
    return ratios


def chart(rows, metric, title):
    data = matched_ratios(rows, metric)
    max_ratio = max(ratio for _, *ratios in data for ratio in ratios)
    axis_max = math.ceil(max(1.05, max_ratio) * 2) / 2
    width = 600
    x_origin = 76
    bar_area = 432
    baseline = x_origin + bar_area / axis_max
    lines = [
        '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 600 504" role="img">',
        f'<title>{title}</title>',
        '<desc>Scalar median divided by batch median. The vertical marker shows parity at one.</desc>',
        f'<rect width="{width}" height="504" fill="white"/>',
        '<g font-family="system-ui, sans-serif" fill="#16283b">',
        f'<text x="24" y="32" font-size="20" font-weight="700">{title}</text>',
        '<text x="24" y="54" font-size="13">Scalar / batch median. Above 1× favors batch.</text>',
        '<rect x="24" y="69" width="15" height="10" fill="#1f608c"/>',
        '<text x="46" y="79" font-size="13">Execution only</text>',
        '<rect x="178" y="69" width="15" height="10" fill="#923934"/>',
        '<text x="200" y="79" font-size="13">End to end</text>',
    ]
    for index, (workload, *ratios) in enumerate(data):
        y = 103 + 31 * index
        lines.append(f'<text x="28" y="{y + 14}" font-size="13">{workload}</text>')
        for offset, ratio, color in zip((0, 12), ratios, ("#1f608c", "#923934"), strict=True):
            length = bar_area * ratio / axis_max
            lines.append(
                f'<rect x="{x_origin}" y="{y + offset}" width="{length:.2f}" height="9" fill="{color}"/>'
            )
            lines.append(
                f'<text x="{x_origin + length + 5:.2f}" y="{y + offset + 8}" '
                f'font-size="10">{ratio:.2f}×</text>'
            )
    lines.extend([
        f'<line x1="{baseline:.2f}" x2="{baseline:.2f}" y1="95" y2="476" '
        'stroke="#334155" stroke-width="1" stroke-dasharray="4 3"/>',
        f'<text x="{baseline:.2f}" y="490" text-anchor="middle" font-size="12">1×</text>',
        '</g>',
        '</svg>',
    ])
    return "\n".join(lines) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("result_dir", type=Path)
    parser.add_argument("--matched-charts", action="store_true")
    args = parser.parse_args()
    with (args.result_dir / "raw_trials.csv").open(newline="") as source:
        rows = list(summarize(csv.DictReader(source)))
    with (args.result_dir / "summary.csv").open("w", newline="") as destination:
        writer = csv.DictWriter(destination, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    if args.matched_charts:
        for name, metric, title in (
            ("runtime", "median_runtime_ns", "Median runtime ratio"),
            ("peak-rss", "median_peak_rss_bytes", "Median peak RSS ratio"),
        ):
            (args.result_dir / f"{name}.svg").write_text(chart(rows, metric, title))


if __name__ == "__main__":
    main()
