//! Demonstrates version pinning through a real local SnapshotStore append.

use std::fs::{self, File};
use std::io;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;

use arrow::array::Int64Array;
use arrow::record_batch::RecordBatch;
use columnscope::BoxError;
use columnscope::bind::bind_query;
use columnscope::execution::BatchOperator;
use columnscope::logical::{LogicalPlan, PLAN_FORMAT_VERSION, QueryPlan};
use columnscope::planner::{PlannedQuery, PlannerOptions, plan_snapshot_query};
use columnscope::schema::{FieldDef, ScalarType, SchemaDef};
use columnscope::snapshot::SnapshotDescriptor;
use columnscope::snapshot_scan::verify_snapshot_checksums;
use parquet::arrow::ArrowWriter;
use serde::Deserialize;
use serde_json::json;

#[derive(Deserialize)]
struct Append {
    current_version: u64,
    receipt: Receipt,
}

#[derive(Deserialize)]
struct Receipt {
    first_commit_id: String,
    replayed: bool,
}

fn main() -> Result<(), BoxError> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [binary] = args.as_slice() else {
        return Err(io::Error::other("usage: pinned_snapshot <snapshotstore-binary>").into());
    };
    let binary = Path::new(binary).canonicalize()?;
    let temporary = tempfile::tempdir()?;
    let table = temporary.path().join("table");
    let schema_path = temporary.path().join("schema.json");
    let a = temporary.path().join("a.parquet");
    let b = temporary.path().join("b.parquet");
    let schema = SchemaDef {
        fields: vec![FieldDef {
            name: "id".into(),
            data_type: ScalarType::Int64,
            nullable: false,
        }],
    };
    fs::write(&schema_path, serde_json::to_vec(&schema)?)?;
    write_batch(&a, &schema, &[10, 11, 12, 13])?;
    write_batch(&b, &schema, &[20, 21, 22, 23])?;

    let store = Store {
        binary: &binary,
        table: &table,
    };
    store.output(store.command("create").arg("--schema").arg(&schema_path))?;
    let first = store.ingest("batch-a", &a)?;
    assert_eq!(first.current_version, 1);
    assert!(!first.receipt.replayed);
    let pinned = store.export()?;
    assert_eq!(pinned.version, 1);
    assert_eq!(pinned.commit_id, first.receipt.first_commit_id);
    assert_eq!(pinned.files.len(), 1);
    let mut reader = query(&table, &pinned)?;
    let first_batch = reader
        .root
        .next_batch()?
        .ok_or_else(|| io::Error::other("pinned reader finished before the concurrent append"))?;
    let mut pinned_ids = ids(&first_batch)?.to_vec();
    assert_eq!(pinned_ids.len(), 2);
    assert!(pinned_ids.iter().all(|id| (10..=13).contains(id)));

    // The external writer publishes version 2 while the reader is still open.
    // Waiting for publication makes the ordering independent of thread timing.
    let second = store.ingest("batch-b", &b)?;
    assert_eq!(second.current_version, 2);
    assert!(!second.receipt.replayed);
    let current = store.export()?;
    assert_eq!(current.version, 2);
    assert_eq!(current.table_id, pinned.table_id);
    assert_eq!(current.commit_id, second.receipt.first_commit_id);
    assert_eq!(current.files.len(), 2);

    pinned_ids.extend(collect_ids(reader.root.as_mut())?);
    pinned_ids.sort_unstable();
    assert_eq!(pinned_ids, [10, 11, 12, 13]);
    let current_ids = collect_ids(query(&table, &current)?.root.as_mut())?;
    assert_eq!(current_ids, [10, 11, 12, 13, 20, 21, 22, 23]);

    let replay = store.ingest("batch-b", &b)?;
    assert!(replay.receipt.replayed);
    assert_eq!(replay.current_version, 2);
    assert_eq!(
        replay.receipt.first_commit_id,
        second.receipt.first_commit_id
    );
    let replayed = store.export()?;
    assert_eq!(replayed, current);
    assert_eq!(
        collect_ids(query(&table, &replayed)?.root.as_mut())?,
        current_ids
    );

    println!(
        "{}",
        serde_json::to_string_pretty(&json!({
            "pinned_version": pinned.version,
            "pinned_ids": pinned_ids,
            "current_version": current.version,
            "current_ids": current_ids,
            "replay_version": replay.current_version,
            "replay_applied": !replay.receipt.replayed,
            "checksums_verified": true,
        }))?
    );
    Ok(())
}

fn write_batch(path: &Path, schema: &SchemaDef, ids: &[i64]) -> Result<(), BoxError> {
    let batch = RecordBatch::try_new(
        Arc::new(schema.to_arrow()?),
        vec![Arc::new(Int64Array::from(ids.to_vec()))],
    )?;
    let mut writer = ArrowWriter::try_new(File::create(path)?, batch.schema(), None)?;
    writer.write(&batch)?;
    writer.close()?;
    Ok(())
}

fn query(table: &Path, descriptor: &SnapshotDescriptor) -> Result<PlannedQuery, BoxError> {
    verify_snapshot_checksums(table, descriptor)?;
    let bound = bind_query(QueryPlan {
        format_version: PLAN_FORMAT_VERSION,
        input_schema: descriptor.schema.clone(),
        plan: LogicalPlan::Scan,
    })?;
    Ok(plan_snapshot_query(
        bound,
        table,
        descriptor,
        PlannerOptions {
            scan_batch_rows: 2,
            ..PlannerOptions::default()
        },
    )?)
}

fn ids(batch: &RecordBatch) -> Result<&[i64], BoxError> {
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .map(|array| array.values().as_ref())
        .ok_or_else(|| io::Error::other("expected Int64 IDs").into())
}

fn collect_ids(reader: &mut dyn BatchOperator) -> Result<Vec<i64>, BoxError> {
    let mut result = Vec::new();
    while let Some(batch) = reader.next_batch()? {
        result.extend_from_slice(ids(&batch)?);
    }
    result.sort_unstable();
    Ok(result)
}

struct Store<'a> {
    binary: &'a Path,
    table: &'a Path,
}

impl Store<'_> {
    fn command(&self, name: &str) -> Command {
        let mut command = Command::new(self.binary);
        command.args([name, "--table"]).arg(self.table);
        command
    }

    fn output(&self, command: &mut Command) -> Result<String, BoxError> {
        let output = command.output()?;
        if !output.status.success() {
            return Err(io::Error::other(format!(
                "{command:?} failed ({}): {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            ))
            .into());
        }
        Ok(String::from_utf8(output.stdout)?)
    }

    fn ingest(&self, batch_id: &str, path: &Path) -> Result<Append, BoxError> {
        let output = self.output(
            self.command("ingest")
                .args(["--batch-id", batch_id, "--input"])
                .arg(path),
        )?;
        Ok(serde_json::from_str(&output)?)
    }

    fn export(&self) -> Result<SnapshotDescriptor, BoxError> {
        Ok(SnapshotDescriptor::from_json(
            &self.output(&mut self.command("export"))?,
        )?)
    }
}
