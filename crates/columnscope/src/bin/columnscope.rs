use std::collections::HashMap;
use std::ffi::OsString;
use std::fs;
use std::io::{self, BufWriter, Seek, Write};
use std::path::{Path, PathBuf};

use arrow::array::{Array, BooleanArray, Float64Array, Int64Array, StringArray};
use arrow::datatypes::DataType;
use columnscope::BoxError;
use columnscope::bind::bind_query;
use columnscope::logical::QueryPlan;
use columnscope::planner::{
    PlannedQuery, PlannerOptions, PlanningMode, plan_query, plan_snapshot_query,
};
use columnscope::snapshot::SnapshotDescriptor;
use columnscope::snapshot_scan::verify_snapshot_checksums;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::Value;

const USAGE: &str = "Usage: columnscope <run|explain> --plan FILE\n\
    (--input FILE | --descriptor FILE --storage-root DIR)\n\
    [--planning unoptimized|optimized] [--batch-size ROWS]\n\
    [--state-budget-bytes BYTES]";

fn main() -> std::process::ExitCode {
    match execute(std::env::args_os().skip(1).collect()) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("columnscope: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

fn execute(arguments: Vec<OsString>) -> Result<(), BoxError> {
    let (command, arguments) = arguments.split_first().ok_or_else(|| invalid(USAGE))?;
    if (command == "--help" || command == "-h") && arguments.is_empty() {
        println!("{USAGE}");
        return Ok(());
    }
    let explain = match command.to_str() {
        Some("run") => false,
        Some("explain") => true,
        _ => return Err(invalid(USAGE)),
    };
    let mut flags = parse_flags(arguments)?;
    let path = flags
        .remove("--plan")
        .ok_or_else(|| invalid("--plan is required"))?;
    let logical = QueryPlan::from_json(&fs::read_to_string(path)?)?;
    let bound = bind_query(logical.clone())?;
    let mut options = PlannerOptions::default();
    if let Some(mode) = flags.remove("--planning") {
        options.mode = match mode.to_str() {
            Some("unoptimized") => PlanningMode::Unoptimized,
            Some("optimized") => PlanningMode::Optimized,
            _ => return Err(invalid("--planning must be unoptimized or optimized")),
        };
    }
    if let Some(size) = flags.remove("--batch-size") {
        options.scan_batch_rows = positive_integer(size, "--batch-size")?;
    }
    if let Some(budget) = flags.remove("--state-budget-bytes") {
        options.aggregate.state_budget_bytes = positive_integer(budget, "--state-budget-bytes")?;
    }
    let mut planned = match (
        flags.remove("--input"),
        flags.remove("--descriptor"),
        flags.remove("--storage-root"),
    ) {
        (Some(input), None, None) => {
            if !explain {
                validate_finite_input(input, options.scan_batch_rows)?;
            }
            plan_query(bound, input, options)?
        }
        (None, Some(descriptor), Some(root)) => {
            let descriptor = SnapshotDescriptor::from_json(&fs::read_to_string(descriptor)?)?;
            let root = PathBuf::from(root);
            if !explain {
                verify_snapshot_checksums(&root, &descriptor)?;
                for file in &descriptor.files {
                    validate_finite_input(&root.join(&file.object_key), options.scan_batch_rows)?;
                }
            }
            plan_snapshot_query(bound, root, &descriptor, options)?
        }
        _ => {
            return Err(invalid(
                "provide --input or both --descriptor and --storage-root",
            ));
        }
    };
    if explain {
        println!(
            "Logical plan\n{}\n\nPhysical plan\n{}",
            serde_json::to_string_pretty(&logical)?,
            planned.explain()
        );
        return Ok(());
    }
    write_results(&mut planned)
}

fn validate_finite_input(path: &Path, batch_size: usize) -> Result<(), BoxError> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(fs::File::open(path)?)?;
    let floats: Vec<_> = builder
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter_map(|(index, field)| (field.data_type() == &DataType::Float64).then_some(index))
        .collect();
    if floats.is_empty() {
        return Ok(());
    }
    // Project only Float64 columns, but inspect every row group before pruning.
    let mask = ProjectionMask::roots(builder.parquet_schema(), floats);
    let reader = builder
        .with_projection(mask)
        .with_batch_size(batch_size)
        .build()?;
    for batch in reader {
        let batch = batch?;
        for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
            let values = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| invalid("expected Float64 during input validation"))?;
            if values.iter().flatten().any(|value| !value.is_finite()) {
                return Err(invalid(&format!(
                    "non-finite Float64 input in {} column {:?}",
                    path.display(),
                    field.name()
                )));
            }
        }
    }
    Ok(())
}

fn parse_flags(arguments: &[OsString]) -> Result<HashMap<&str, &Path>, BoxError> {
    if !arguments.len().is_multiple_of(2) {
        return Err(invalid("options must be supplied as flag/value pairs"));
    }
    let mut flags = HashMap::new();
    for pair in arguments.chunks_exact(2) {
        match pair[0].to_str() {
            Some(
                flag @ ("--plan"
                | "--input"
                | "--descriptor"
                | "--storage-root"
                | "--planning"
                | "--batch-size"
                | "--state-budget-bytes"),
            ) => {
                if flags.insert(flag, Path::new(&pair[1])).is_some() {
                    return Err(invalid(&format!("duplicate option {flag}")));
                }
            }
            _ => return Err(invalid(&format!("unknown option {:?}", pair[0]))),
        }
    }
    Ok(flags)
}

fn positive_integer(value: &Path, flag: &str) -> Result<usize, BoxError> {
    value
        .to_str()
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&n| n > 0)
        .ok_or_else(|| invalid(&format!("{flag} requires a positive integer")))
}

fn write_results(planned: &mut PlannedQuery) -> Result<(), BoxError> {
    // Stage output on disk so execution errors never leave partial JSON on stdout.
    let mut staged = BufWriter::new(tempfile::tempfile()?);
    let schema = planned.root.schema();
    let names: Vec<_> = schema.fields().iter().map(|field| field.name()).collect();
    staged.write_all(b"{\"columns\":")?;
    serde_json::to_writer(&mut staged, &names)?;
    staged.write_all(b",\"rows\":[")?;
    let mut first = true;
    while let Some(batch) = planned.root.next_batch()? {
        for row in 0..batch.num_rows() {
            if !first {
                staged.write_all(b",")?;
            }
            first = false;
            let values = batch
                .columns()
                .iter()
                .map(|column| json_value(column.as_ref(), row))
                .collect::<Result<Vec<_>, _>>()?;
            serde_json::to_writer(&mut staged, &values)?;
        }
    }
    staged.write_all(b"]}\n")?;
    let mut staged = staged.into_inner()?;
    staged.rewind()?;
    io::copy(&mut staged, &mut io::stdout().lock())?;
    Ok(())
}

fn json_value(column: &dyn Array, row: usize) -> Result<Value, BoxError> {
    if column.is_null(row) {
        return Ok(Value::Null);
    }
    let array = column.as_any();
    if let Some(array) = array.downcast_ref::<Int64Array>() {
        Ok(array.value(row).into())
    } else if let Some(array) = array.downcast_ref::<Float64Array>() {
        let number = serde_json::Number::from_f64(array.value(row))
            .ok_or_else(|| invalid("results contain a non-finite Float64"))?;
        Ok(Value::Number(number))
    } else if let Some(array) = array.downcast_ref::<BooleanArray>() {
        Ok(array.value(row).into())
    } else if let Some(array) = array.downcast_ref::<StringArray>() {
        Ok(array.value(row).into())
    } else {
        Err(invalid(&format!(
            "unsupported result type {}",
            column.data_type()
        )))
    }
}

fn invalid(message: &str) -> BoxError {
    io::Error::new(io::ErrorKind::InvalidInput, message).into()
}
