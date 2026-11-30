# Query and snapshot demo

## Run a standalone plan

```sh
cargo build --locked --release --bin columnscope --bin parquet-fixture
target/release/parquet-fixture /tmp/events.parquet
target/release/columnscope run --input /tmp/events.parquet \
  --plan fixtures/plans/filter_project_v1.json
target/release/columnscope explain --input /tmp/events.parquet \
  --plan fixtures/plans/filter_project_v1.json --planning optimized
target/release/columnscope run --input /tmp/events.parquet \
  --plan fixtures/plans/aggregate_v1.json --batch-size 2
```

The fixture filter returns event IDs 0 and 3 in `north`. The aggregation
plan groups the fixture by region. Repeating it with `--state-budget-bytes 1`
demonstrates a controlled memory error. To see a binding error, use a Float64
column as the predicate of the filter:

```sh
jq '.plan.input.predicate = {"type":"column","name":"metric"}' \
  fixtures/plans/filter_project_v1.json > /tmp/invalid-plan.json
target/release/columnscope run --input /tmp/events.parquet --plan /tmp/invalid-plan.json
```

The CLI stages result JSON in an anonymous temporary file before emitting
it. An execution failure exits nonzero without a partial result document.
The available temporary disk space bounds the size of a result. Row order
is unspecified. Before executing, the CLI checks all top-level Float64 columns
for NaN and infinity, including columns or row groups the plan would skip.
The validation pass reads only the floating-point columns. Snapshot queries
also verify file checksums before execution.
Use `--descriptor snapshot.json --storage-root TABLE_DIR` in place of
`--input` for an exported version. Explain opens the selected input to
inspect metadata and shows the physical scan without executing the query.

## See row-group pruning

```sh
cargo run --locked --release --bin generate-benchmark-data -- /tmp/columnscope-data
target/release/columnscope explain --input /tmp/columnscope-data/clustered.parquet \
  --plan benchmarks/workloads/q03.json --planning optimized
```

For the frozen clustered input, Q03 selects two of eight columns and one of
16 row groups. The physical tree still includes a filter for rows inside
that group. The [benchmark report](BENCHMARKS.md) shows matching scalar and
batch answers across all twelve workloads, along with measured runtime and
memory for each mode.

## Read a pinned snapshot during an append

ColumnScope accepts the immutable file list exported by SnapshotStore. A query
opens that list once and can continue using it while a writer publishes a new
version of the same table.

Build SnapshotStore's local CLI in its checkout:

```sh
cargo build --locked --release -p snapshotstore --bin snapshotstore
```

Run the example from the ColumnScope workspace. The command assumes the two
checkouts are siblings.

```sh
cargo run --locked --release -p columnscope --example pinned_snapshot -- \
  ../SnapshotStore/target/release/snapshotstore
```

The example creates a temporary local table with a single Int64 column and
ingests batch A. It plans a ColumnScope scan over exported version 1 and
consumes the first two rows. With that scan still live, an external
SnapshotStore process appends batch B and publishes version 2. The pinned scan
then drains its remaining rows. A fresh scan reads version 2. Replaying batch
B returns the original receipt and leaves the exported descriptor unchanged.
Every scanned descriptor is checked against its declared file checksums.

| Check | Version | IDs, sorted for display |
|---|---:|---|
| Pinned read | 1 | 10, 11, 12, 13 |
| Fresh read | 2 | 10, 11, 12, 13, 20, 21, 22, 23 |
| Fresh read after replay | 2 | 10, 11, 12, 13, 20, 21, 22, 23 |

The program prints JSON only after these assertions pass. The append
deliberately completes between pulls, making the test independent of timing
and machine speed. It demonstrates snapshot isolation for a local table.
The example's input files are uncompressed Parquet, and the snapshot files
use SnapshotStore's Zstandard encoding.
