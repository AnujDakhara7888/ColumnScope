# Focused benchmark measurements

This run retained ten fresh-process measurements per configuration after
three warmups. All 650 processes matched DuckDB 2.0.0 for row counts and
typed result digests. The run used one thread on macOS 26.6.2 (Apple silicon)
and retained the operating system page cache. Both Parquet inputs matched
the committed byte checksums.

- [Raw trials](raw_trials.csv)
- [Per-configuration median and p95](summary.csv)
- [Oracle validation](query_validation.json)
- [Environment and source revision](environment.json)
- [Dataset manifest](dataset_manifest.json)

The four planning stages add one rule at a time. The scan counters report
columns and row groups selected during planning. End-to-end timings include
planning, Parquet decode, execution, and result consumption. Peak RSS
covers the full trial process. See the [benchmark report](../../../docs/BENCHMARKS.md).
