use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::Arc;

use arrow::array::Float64Array;
use arrow::record_batch::RecordBatch;
use columnscope::snapshot::SnapshotDescriptor;
use parquet::arrow::ArrowWriter;
use serde_json::Value;
use sha2::{Digest, Sha256};

const FILTER_PLAN: &str = include_str!("../../../fixtures/plans/filter_project_v1.json");
const AGGREGATE_PLAN: &str = include_str!("../../../fixtures/plans/aggregate_v1.json");
const ORACLE: &str = include_str!("../../../fixtures/oracles/filter_project_v1.json");
const DESCRIPTOR: &str = include_str!("../../../fixtures/snapshots/descriptor_v1.json");

fn fixture() -> (tempfile::TempDir, PathBuf, PathBuf) {
    let root = tempfile::tempdir().unwrap();
    let input = root.path().join("fixture.parquet");
    let plan = root.path().join("plan.json");
    columnscope::write_fixture(&input).unwrap();
    fs::write(&plan, FILTER_PLAN).unwrap();
    (root, input, plan)
}

fn cli(command: &str, plan: &Path) -> Command {
    let mut cli = Command::new(env!("CARGO_BIN_EXE_columnscope"));
    cli.args([command, "--plan"]).arg(plan);
    cli
}

fn result(output: Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn query_returns_fixture_oracle_in_both_planning_modes() {
    let (_root, input, plan) = fixture();
    let expected: Value = serde_json::from_str(ORACLE).unwrap();
    for mode in ["unoptimized", "optimized"] {
        let output = cli("run", &plan)
            .arg("--input")
            .arg(&input)
            .args(["--planning", mode, "--batch-size", "1"])
            .output()
            .unwrap();
        assert_eq!(result(output), expected);
    }
}

#[test]
fn explain_shows_logical_and_physical_plans() {
    let (_root, input, plan) = fixture();
    let output = cli("explain", &plan)
        .arg("--input")
        .arg(&input)
        .args(["--planning", "optimized"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("Logical plan\n{"));
    assert!(stdout.contains("\"type\": \"filter\""));
    assert!(stdout.contains("Physical plan\nmode=optimized"));
    assert!(stdout.contains("ParquetScan"));
}

#[test]
fn invalid_type_and_group_budget_fail_without_result_output() {
    let (_root, input, plan) = fixture();
    let mut invalid: Value = serde_json::from_str(FILTER_PLAN).unwrap();
    invalid["plan"]["input"]["predicate"] = serde_json::json!({
        "type": "column",
        "name": "metric",
    });
    fs::write(&plan, serde_json::to_vec(&invalid).unwrap()).unwrap();
    let bad_type = cli("run", &plan)
        .arg("--input")
        .arg(&input)
        .output()
        .unwrap();
    assert!(!bad_type.status.success());
    assert!(bad_type.stdout.is_empty());
    assert!(String::from_utf8_lossy(&bad_type.stderr).contains("Boolean"));

    fs::write(&plan, AGGREGATE_PLAN).unwrap();
    let budget = cli("run", &plan)
        .arg("--input")
        .arg(&input)
        .args(["--state-budget-bytes", "1"])
        .output()
        .unwrap();
    assert!(!budget.status.success());
    assert!(budget.stdout.is_empty());
    assert!(String::from_utf8_lossy(&budget.stderr).contains("budget"));
}

#[test]
fn descriptor_query_verifies_file_contents() {
    let (root, input, plan) = fixture();
    let bytes = fs::read(&input).unwrap();
    let descriptor_path = root.path().join("snapshot.json");
    let mut descriptor = SnapshotDescriptor::from_json(DESCRIPTOR).unwrap();
    let file = &mut descriptor.files[0];
    file.object_key = "fixture.parquet".into();
    file.byte_size = bytes.len() as u64;
    file.checksum.value = Sha256::digest(&bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    fs::write(&descriptor_path, serde_json::to_vec(&descriptor).unwrap()).unwrap();
    let mut command = cli("run", &plan);
    command
        .arg("--descriptor")
        .arg(&descriptor_path)
        .arg("--storage-root")
        .arg(root.path());
    assert_eq!(
        result(command.output().unwrap()),
        serde_json::from_str::<Value>(ORACLE).unwrap()
    );

    descriptor.files[0].checksum.value = "f".repeat(64);
    fs::write(&descriptor_path, serde_json::to_vec(&descriptor).unwrap()).unwrap();
    let corrupt = command.output().unwrap();
    assert!(!corrupt.status.success());
    assert!(corrupt.stdout.is_empty());
    assert!(String::from_utf8_lossy(&corrupt.stderr).contains("SHA-256"));
}

#[test]
fn a_late_serialization_error_discards_staged_rows() {
    let (_root, input, plan) = fixture();
    let fixture = columnscope::fixture_batch().unwrap();
    let mut columns = fixture.columns().to_vec();
    columns[1] = Arc::new(Float64Array::from(vec![1.5, 2.0, 3.0, f64::INFINITY]));
    let batch = RecordBatch::try_new(fixture.schema(), columns).unwrap();
    let mut writer =
        ArrowWriter::try_new(File::create(&input).unwrap(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let mut scan: Value = serde_json::from_str(FILTER_PLAN).unwrap();
    scan["plan"] = serde_json::json!({"type":"scan"});
    fs::write(&plan, serde_json::to_vec(&scan).unwrap()).unwrap();
    let output = cli("run", &plan)
        .arg("--input")
        .arg(&input)
        .args(["--batch-size", "1"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).contains("non-finite"));
}
