# Read a pinned snapshot during an append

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
