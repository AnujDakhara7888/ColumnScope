#!/usr/bin/env python3
"""Measure the focused end-to-end batch comparisons on the frozen layouts."""

import argparse
from pathlib import Path

from scripts.run_benchmark_matrix import (
    execute_schedule,
    load_manifest,
    read_oracle,
    run,
    shuffled_rounds,
    validate_source,
    write_outputs,
)


def configurations():
    pairs = [
        (workload, planning, "random", 8192)
        for workload, plans in (
            ("Q02", ("unoptimized", "projection_only")),
            ("Q12", ("unoptimized", "optimized")),
        )
        for planning in plans
    ]
    pairs.extend(
        (workload, "optimized", "random", size)
        for workload in ("Q09", "Q11")
        for size in (1024, 8192, 65536)
    )
    pairs.extend(
        (f"Q{number:02d}", planning, layout, 8192)
        for layout in ("random", "clustered")
        for number in range(3, 8)
        for planning in ("unoptimized", "projection_only", "filter_pushdown", "optimized")
    )
    return [
        (workload, "end_to_end", "batch", planning, layout, size)
        for workload, planning, layout, size in pairs
    ]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--datasets", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--source-sha", required=True)
    parser.add_argument("--warmups", type=int, default=3)
    parser.add_argument("--repetitions", type=int, default=10)
    parser.add_argument("--order-seed", type=int, default=42)
    args = parser.parse_args()
    if args.warmups < 0 or args.repetitions < 1:
        parser.error("warmups must be nonnegative and repetitions must be positive")
    if args.output_dir.exists():
        parser.error(f"output directory already exists: {args.output_dir}")
    args.benchmarks_dir = Path("benchmarks")
    args.dataset_manifest = args.benchmarks_dir / "dataset_manifest.json"
    args.cargo_lock = Path("Cargo.lock")
    args.trial_binary = Path("target/release/columnscope-bench-trial")
    args.threads = 1
    validate_source(args.source_sha)
    run(["cargo", "build", "--locked", "--release", "--bin", "columnscope-bench-trial"])

    cases = configurations()
    layouts = {}
    for layout in ("random", "clustered"):
        args.input = args.datasets / f"{layout}.parquet"
        _, record = load_manifest(args.dataset_manifest, layout, args.input)
        workloads = sorted({case[0] for case in cases if case[4] == layout})
        oracle, duckdb_version = read_oracle(args, workloads)
        layouts[layout] = (args.input, record["sha256"], oracle)
    common = layouts["random"][2].keys() & layouts["clustered"][2].keys()
    if any(layouts["random"][2][q] != layouts["clustered"][2][q] for q in common):
        raise ValueError("DuckDB results differ between equivalent layouts")

    records, environment = execute_schedule(
        args, shuffled_rounds(cases, args.warmups, args.repetitions, args.order_seed), layouts
    )
    for record in records:
        if not (
            0 <= record["projected_columns"] <= record["source_columns"]
            and 0 <= record["selected_row_groups"] <= record["total_row_groups"]
            and record["filter_pushdowns"] >= 0
        ):
            raise ValueError(f"invalid scan counts for measurement {record['sequence']}")
    for layout, (path, checksum, _) in layouts.items():
        if load_manifest(args.dataset_manifest, layout, path)[1]["sha256"] != checksum:
            raise ValueError(f"{layout} manifest changed during measurements")
    validation = {
        "format_version": 1,
        "source_sha": args.source_sha,
        "duckdb_version": duckdb_version,
        "warmups_per_configuration": args.warmups,
        "measured_trials_per_configuration": args.repetitions,
        "configurations": [
            {
                "workload": workload,
                "mode": mode,
                "engine": engine,
                "planning": planning,
                "layout": layout,
                "batch_size": size,
                "result_rows": layouts[layout][2][workload][0],
                "result_checksum": layouts[layout][2][workload][1],
            }
            for workload, mode, engine, planning, layout, size in cases
        ],
        "status": "match",
    }
    write_outputs(args, records, environment, validation)
    print(f"validated {len(cases)} configurations and retained {len(records)} measurements")


if __name__ == "__main__":
    main()
