//! End-to-end contract checks for the dedicated geometry-sidecar binary.

mod common;

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::Command;

use arrow_array::{Array, BinaryArray, Int64Array, ListArray, RecordBatch, UInt32Array};
use arrow_select::concat::concat_batches;
use arrow_select::take::take;
use osm_pbf_parquet::node_location::NodeLocationStore;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn output_dir(label: &str) -> PathBuf {
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(label);
    if path.is_dir() {
        std::fs::remove_dir_all(&path).expect("failed to clear test output");
    } else if path.exists() {
        std::fs::remove_file(&path).expect("failed to clear test output file");
    }
    path
}

fn run(input: &Path, output: &Path) -> std::process::ExitStatus {
    run_profile(input, output, "complete")
}

fn run_profile(input: &Path, output: &Path, profile: &str) -> std::process::ExitStatus {
    Command::new(env!("CARGO_BIN_EXE_osm-pbf-geometry"))
        .arg("--input")
        .arg(input)
        .arg("--output")
        .arg(output)
        .arg("--profile")
        .arg(profile)
        .arg("--worker-threads")
        .arg("2")
        .arg("--node-memory-mb")
        .arg("1")
        .status()
        .expect("failed to run geometry binary")
}

fn run_inline(input: &Path, output: &Path, layout: &str) -> std::process::ExitStatus {
    Command::new(env!("CARGO_BIN_EXE_osm-pbf-geometry"))
        .arg("--input")
        .arg(input)
        .arg("--output")
        .arg(output)
        .arg("--output-layout")
        .arg(layout)
        .arg("--worker-threads")
        .arg("2")
        .arg("--node-memory-mb")
        .arg("1")
        .status()
        .expect("failed to run inline geometry binary")
}

fn run_density_inline(input: &Path, output: &Path, telemetry: &Path) -> std::process::ExitStatus {
    if telemetry.exists() {
        std::fs::remove_file(telemetry).expect("failed to clear spatial telemetry");
    }
    Command::new(env!("CARGO_BIN_EXE_osm-pbf-geometry"))
        .arg("--input")
        .arg(input)
        .arg("--output")
        .arg(output)
        .arg("--output-layout")
        .arg("inline-spatial")
        .arg("--spatial-cut-strategy")
        .arg("node-density")
        .arg("--spatial-density-bins")
        .arg("16")
        .arg("--spatial-buckets")
        .arg("4")
        .arg("--spatial-active-writers")
        .arg("4")
        .arg("--spatial-buffer-mb")
        .arg("1")
        .arg("--worker-threads")
        .arg("2")
        .arg("--node-memory-mb")
        .arg("1")
        .env("BENCH_PHASES_JSON", telemetry)
        .status()
        .expect("failed to run density-weighted inline geometry binary")
}

fn run_relation_topology(
    input: &Path,
    output: &Path,
    scratch: &Path,
    telemetry: &Path,
    worker_threads: usize,
) -> std::process::ExitStatus {
    run_relation_topology_layout(input, output, scratch, telemetry, worker_threads, "sidecar")
}

fn run_relation_topology_layout(
    input: &Path,
    output: &Path,
    scratch: &Path,
    telemetry: &Path,
    worker_threads: usize,
    layout: &str,
) -> std::process::ExitStatus {
    std::fs::create_dir_all(scratch).expect("failed to create relation scratch parent");
    if telemetry.exists() {
        std::fs::remove_file(telemetry).expect("failed to clear topology telemetry");
    }
    Command::new(env!("CARGO_BIN_EXE_osm-pbf-geometry"))
        .arg("--input")
        .arg(input)
        .arg("--output")
        .arg(output)
        .arg("--output-layout")
        .arg(layout)
        .arg("--profile")
        .arg("overture-base")
        .arg("--experimental-relation-topology")
        .arg("--relation-scratch-dir")
        .arg(scratch)
        .arg("--relation-scratch-limit-gb")
        .arg("1")
        .arg("--worker-threads")
        .arg(worker_threads.to_string())
        .arg("--node-memory-mb")
        .arg("1")
        .env("BENCH_PHASES_JSON", telemetry)
        .status()
        .expect("failed to run experimental relation topology")
}

fn run_mmap_rank(
    input: &Path,
    output: &Path,
    scratch: &Path,
    report_only: bool,
    keep: bool,
) -> std::process::ExitStatus {
    std::fs::create_dir_all(scratch).expect("failed to create mmap scratch parent");
    let mut command = Command::new(env!("CARGO_BIN_EXE_osm-pbf-geometry"));
    command
        .arg("--input")
        .arg(input)
        .arg("--output")
        .arg(output)
        .arg("--worker-threads")
        .arg("2")
        .arg("--node-backend")
        .arg("mmap-rank")
        .arg("--node-scratch-dir")
        .arg(scratch)
        .arg("--node-scratch-limit-gb")
        .arg("1");
    if report_only {
        command.arg("--node-index-report-only");
    }
    if keep {
        command.arg("--keep-node-index");
    }
    command
        .status()
        .expect("failed to run mmap-rank geometry binary")
}

fn rows(output: &Path, partition: &str) -> Vec<(i64, Option<Vec<u8>>)> {
    let directory = output.join(format!("type={partition}"));
    let mut paths: Vec<_> = std::fs::read_dir(&directory)
        .unwrap_or_else(|error| panic!("missing {}: {error}", directory.display()))
        .map(|entry| entry.expect("failed to read output entry").path())
        .collect();
    paths.sort();

    let mut rows = Vec::new();
    for path in paths {
        let reader = ParquetRecordBatchReaderBuilder::try_new(
            File::open(path).expect("failed to open geometry parquet"),
        )
        .expect("failed to inspect geometry parquet")
        .build()
        .expect("failed to build geometry parquet reader");
        for batch in reader {
            let batch = batch.expect("failed to read geometry batch");
            let ids = batch
                .column_by_name("id")
                .expect("missing id")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id must be int64");
            let geometries = batch
                .column_by_name("geometry")
                .expect("missing geometry")
                .as_any()
                .downcast_ref::<BinaryArray>()
                .expect("geometry must be binary WKB");
            rows.extend((0..batch.num_rows()).map(|row| {
                (
                    ids.value(row),
                    (!geometries.is_null(row)).then(|| geometries.value(row).to_vec()),
                )
            }));
        }
    }
    rows
}

fn all_columns_sorted_by_id(output: &Path, partition: &str) -> RecordBatch {
    let directory = output.join(format!("type={partition}"));
    let mut paths = std::fs::read_dir(&directory)
        .unwrap_or_else(|error| panic!("missing {}: {error}", directory.display()))
        .map(|entry| entry.expect("failed to read output entry").path())
        .collect::<Vec<_>>();
    paths.sort();
    let mut batches = Vec::new();
    for path in paths {
        let reader = ParquetRecordBatchReaderBuilder::try_new(
            File::open(path).expect("failed to open inline parquet"),
        )
        .expect("failed to inspect inline parquet")
        .build()
        .expect("failed to build inline parquet reader");
        batches.extend(reader.map(|batch| batch.expect("failed to read inline batch")));
    }
    let schema = batches
        .first()
        .expect("inline partition must contain a batch")
        .schema();
    let combined = concat_batches(&schema, &batches).expect("failed to concatenate inline rows");
    let ids = combined
        .column_by_name("id")
        .expect("missing id")
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id must be int64");
    let mut order = (0..combined.num_rows()).collect::<Vec<_>>();
    order.sort_by_key(|&row| ids.value(row));
    let indices = UInt32Array::from_iter_values(
        order
            .into_iter()
            .map(|row| u32::try_from(row).expect("test partition fits u32")),
    );
    let columns = combined
        .columns()
        .iter()
        .map(|column| take(column.as_ref(), &indices, None).expect("failed to reorder inline rows"))
        .collect();
    RecordBatch::try_new(schema, columns).expect("failed to build canonical inline batch")
}

fn assert_all_inline_columns_equal(expected: &Path, actual: &Path, partition: &str) {
    let expected = all_columns_sorted_by_id(expected, partition);
    let actual = all_columns_sorted_by_id(actual, partition);
    assert_eq!(actual.schema(), expected.schema());
    assert_eq!(actual.num_rows(), expected.num_rows());
    for (index, (actual_column, expected_column)) in
        actual.columns().iter().zip(expected.columns()).enumerate()
    {
        assert!(
            actual_column.as_ref() == expected_column.as_ref(),
            "column {} ({}) differs",
            index,
            actual.schema().field(index).name()
        );
    }
}

fn wkb_type(wkb: &[u8]) -> u32 {
    assert_eq!(wkb.first(), Some(&1), "expected little-endian WKB");
    u32::from_le_bytes(wkb[1..5].try_into().expect("missing WKB type"))
}

#[test]
fn sorted_nodes_and_ways_stream_to_the_sidecar_and_relations_stop_the_reader() {
    let input = common::write_geometry_pbf("geometry-pipeline-input");
    let output = output_dir("geometry-pipeline-output");
    assert!(run(&input, &output).success());

    let node_rows = rows(&output, "node");
    assert_eq!(node_rows.len(), 4);
    assert!(
        node_rows
            .iter()
            .all(|(_, geometry)| wkb_type(geometry.as_deref().expect("null node")) == 1)
    );

    let way_rows = rows(&output, "way");
    assert_eq!(
        way_rows.iter().map(|row| row.0).collect::<Vec<_>>(),
        [10, 11]
    );
    assert_eq!(
        way_rows
            .iter()
            .map(|row| wkb_type(row.1.as_deref().expect("null way")))
            .collect::<Vec<_>>(),
        [2, 3]
    );
    assert!(!output.join("type=relation").exists());

    // A rerun must not leave stale higher-numbered files from old output.
    assert!(!run(&input, &output).success());
}

#[test]
fn inline_id_preserves_raw_rows_and_exact_sidecar_geometry() {
    let input = common::write_geometry_pbf("geometry-inline-id-input");
    let sidecar = output_dir("geometry-inline-id-sidecar");
    let inline = output_dir("geometry-inline-id-output");
    assert!(run(&input, &sidecar).success());
    assert!(run_inline(&input, &inline, "inline-id").success());

    assert_eq!(rows(&inline, "node"), rows(&sidecar, "node"));
    assert_eq!(rows(&inline, "way"), rows(&sidecar, "way"));

    let path = std::fs::read_dir(inline.join("type=way"))
        .expect("missing inline way partition")
        .next()
        .expect("missing inline way file")
        .expect("failed to read inline way entry")
        .path();
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(path).expect("failed to open inline parquet"),
    )
    .expect("failed to inspect inline parquet");
    let fields = builder
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect::<Vec<_>>();
    assert_eq!(
        fields,
        [
            "id",
            "tags",
            "lat",
            "lon",
            "nds",
            "members",
            "changeset",
            "timestamp",
            "uid",
            "user",
            "version",
            "visible",
            "geometry",
            "bbox",
        ]
    );
}

#[test]
fn inline_spatial_preserves_exact_geometry_across_hilbert_lanes() {
    let input = common::write_geometry_pbf("geometry-inline-spatial-input");
    let inline_id = output_dir("geometry-inline-spatial-id");
    let spatial = output_dir("geometry-inline-spatial-output");
    assert!(run_inline(&input, &inline_id, "inline-id").success());
    assert!(run_inline(&input, &spatial, "inline-spatial").success());

    for partition in ["node", "way"] {
        let mut expected = rows(&inline_id, partition);
        let mut actual = rows(&spatial, partition);
        expected.sort_by_key(|row| row.0);
        actual.sort_by_key(|row| row.0);
        assert_eq!(actual, expected);
        assert_all_inline_columns_equal(&inline_id, &spatial, partition);
        let filenames = std::fs::read_dir(spatial.join(format!("type={partition}")))
            .expect("missing spatial partition")
            .map(|entry| {
                entry
                    .expect("failed to read spatial entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect::<Vec<_>>();
        assert!(
            filenames
                .iter()
                .all(|name| name.contains("_b") || name.contains("_overflow"))
        );
    }
}

#[test]
fn density_weighted_multiplexed_spatial_output_preserves_exact_inline_rows() {
    let input = common::write_geometry_pbf("geometry-inline-density-input");
    let inline_id = output_dir("geometry-inline-density-id");
    let first = output_dir("geometry-inline-density-first");
    let second = output_dir("geometry-inline-density-second");
    let first_telemetry = output_dir("geometry-inline-density-first.json");
    let second_telemetry = output_dir("geometry-inline-density-second.json");
    assert!(run_inline(&input, &inline_id, "inline-id").success());
    assert!(run_density_inline(&input, &first, &first_telemetry).success());
    assert!(run_density_inline(&input, &second, &second_telemetry).success());

    for partition in ["node", "way"] {
        let mut expected = rows(&inline_id, partition);
        let mut actual = rows(&first, partition);
        expected.sort_by_key(|row| row.0);
        actual.sort_by_key(|row| row.0);
        assert_eq!(actual, expected);
        assert_all_inline_columns_equal(&inline_id, &first, partition);

        let first_names = partition_file_names(&first, partition);
        let second_names = partition_file_names(&second, partition);
        assert_eq!(first_names, second_names);
    }
    let telemetry = std::fs::read_to_string(&first_telemetry)
        .expect("missing density-weighted spatial telemetry");
    assert!(telemetry.contains("\"spatial_cut_strategy\": \"node-density\""));
    assert!(telemetry.contains("\"spatial_node_density_prescan\""));
    assert!(telemetry.contains("\"bounded_spatial_layout_write\""));
    assert!(telemetry.contains("\"writer_limit\": 4"));
    assert!(telemetry.contains("\"ordinary_lane_eviction_risk\": false"));
    assert!(telemetry.contains("\"peak_active_writers\": 4"));
    assert!(telemetry.contains("\"peak_parquet_encoder_bytes\":"));
    assert!(telemetry.contains("\"peak_encoded_row_group_bytes\":"));
    assert!(telemetry.contains("\"estimated_multipart_buffer_bytes\":"));
    assert!(telemetry.contains("\"underlying_prefetch_bytes\": null"));
    assert!(
        std::fs::read_to_string(&second_telemetry)
            .unwrap()
            .contains("\"peak_active_writers\": 4")
    );
}

fn partition_file_names(output: &Path, partition: &str) -> Vec<String> {
    let mut names = std::fs::read_dir(output.join(format!("type={partition}")))
        .expect("missing spatial partition")
        .map(|entry| {
            entry
                .expect("failed to read spatial entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .collect::<Vec<_>>();
    names.sort();
    names
}

#[test]
fn input_without_an_explicit_sort_contract_is_rejected() {
    let input = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/golden.osm.pbf");
    let output = output_dir("geometry-pipeline-unsorted-output");
    assert!(!run(&input, &output).success());
    assert!(!output.exists(), "rejected input created output files");
}

#[test]
fn overture_base_profile_separates_public_roots_from_relation_way_inputs() {
    let input = common::write_geometry_pbf("geometry-base-profile-input");
    let output = output_dir("geometry-base-profile-output");
    assert!(run_profile(&input, &output, "overture-base").success());

    // The synthetic nodes are untagged: they remain in the coordinate index
    // for selected ways but do not become Point rows in the Base sidecar.
    assert!(!output.join("type=node").exists());

    let way_rows = rows(&output, "way");
    assert_eq!(way_rows.len(), 1);
    assert_eq!(way_rows[0].0, 11);
    assert_eq!(wkb_type(way_rows[0].1.as_deref().expect("null way")), 3);

    // Relation 20 selects untagged way 10 as a dependency. It is deliberately
    // a raw LineString, while lowercase subarea way 11 is excluded here.
    let relation_way_rows = rows(&output, "relation_way");
    assert_eq!(relation_way_rows.len(), 1);
    assert_eq!(relation_way_rows[0].0, 10);
    assert_eq!(
        wkb_type(
            relation_way_rows[0]
                .1
                .as_deref()
                .expect("null relation way")
        ),
        2
    );
    assert!(!output.join("type=relation").exists());
}

#[test]
fn experimental_base_relation_topology_emits_valid_and_null_rows() {
    let input = common::write_relation_topology_pbf("geometry-relation-topology-input");
    let output = output_dir("geometry-relation-topology-output");
    let scratch = output_dir("geometry-relation-topology-scratch");
    let telemetry =
        Path::new(env!("CARGO_TARGET_TMPDIR")).join("geometry-relation-topology-phases.json");
    assert!(run_relation_topology(&input, &output, &scratch, &telemetry, 1).success());

    let relation_rows = rows(&output, "relation");
    assert_eq!(
        relation_rows.iter().map(|row| row.0).collect::<Vec<_>>(),
        [100, 101]
    );
    assert_eq!(
        wkb_type(
            relation_rows[0]
                .1
                .as_deref()
                .expect("valid relation became null")
        ),
        3
    );
    assert!(
        relation_rows[1].1.is_none(),
        "dangling relation must retain its row with null geometry"
    );

    assert_eq!(
        rows(&output, "relation_way")
            .iter()
            .map(|row| row.0)
            .collect::<Vec<_>>(),
        [10, 11, 12, 13]
    );
    assert!(scratch.exists(), "relation scratch parent was removed");
    assert_eq!(
        std::fs::read_dir(&scratch).unwrap().count(),
        0,
        "deferred cleanup left its unique relation store child"
    );

    let telemetry = std::fs::read_to_string(telemetry).expect("missing topology telemetry");
    assert!(telemetry.contains("i_overlay=8.0.0"));
    assert!(telemetry.contains("not-jts-exact"));
    assert!(telemetry.contains("\"relation_rows\": 2"));
    assert!(telemetry.contains("\"null_relations\": 1"));
    assert!(telemetry.contains("\"topology_workers\": 1"));

    let parallel_output = output_dir("geometry-relation-topology-parallel-output");
    let parallel_scratch = output_dir("geometry-relation-topology-parallel-scratch");
    let parallel_telemetry = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("geometry-relation-topology-parallel-phases.json");
    assert!(
        run_relation_topology(
            &input,
            &parallel_output,
            &parallel_scratch,
            &parallel_telemetry,
            4,
        )
        .success()
    );
    assert_eq!(
        rows(&parallel_output, "relation"),
        relation_rows,
        "parallel relation scheduling changed row order or WKB bytes"
    );
    let parallel_telemetry =
        std::fs::read_to_string(parallel_telemetry).expect("missing parallel topology telemetry");
    assert!(parallel_telemetry.contains("\"topology_workers\": 4"));

    let inline_output = output_dir("geometry-relation-topology-inline-output");
    let inline_scratch = output_dir("geometry-relation-topology-inline-scratch");
    let inline_telemetry = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("geometry-relation-topology-inline-phases.json");
    assert!(
        run_relation_topology_layout(
            &input,
            &inline_output,
            &inline_scratch,
            &inline_telemetry,
            1,
            "inline-id",
        )
        .success()
    );
    assert_eq!(rows(&inline_output, "relation"), relation_rows);
    assert!(
        !inline_output.join("type=relation_way").exists(),
        "inline layout published a temporary relation-way sidecar"
    );

    let relation_path = std::fs::read_dir(inline_output.join("type=relation"))
        .expect("missing inline relation partition")
        .next()
        .expect("missing inline relation file")
        .expect("failed to read inline relation entry")
        .path();
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(
        File::open(relation_path).expect("failed to open inline relation parquet"),
    )
    .expect("failed to inspect inline relation parquet")
    .build()
    .expect("failed to build inline relation reader");
    let batch = reader
        .next()
        .expect("missing inline relation batch")
        .expect("failed to read inline relation batch");
    let members = batch
        .column_by_name("members")
        .expect("missing raw relation members")
        .as_any()
        .downcast_ref::<ListArray>()
        .expect("relation members must be a list");
    assert_eq!(members.value_length(0), 4);
    assert_eq!(members.value_length(1), 1);
}

#[test]
fn mmap_rank_backend_builds_the_same_geometry_and_cleans_only_its_child() {
    let input = common::write_geometry_pbf("geometry-mmap-input");
    let output = output_dir("geometry-mmap-output");
    let scratch = output_dir("geometry-mmap-scratch");
    assert!(run_mmap_rank(&input, &output, &scratch, false, false).success());

    assert_eq!(rows(&output, "node").len(), 4);
    assert_eq!(
        rows(&output, "way")
            .iter()
            .map(|row| wkb_type(row.1.as_deref().expect("null way")))
            .collect::<Vec<_>>(),
        [2, 3]
    );
    assert!(scratch.exists(), "scratch parent was removed");
    assert_eq!(
        std::fs::read_dir(&scratch).unwrap().count(),
        0,
        "delete-on-drop left its unique run child"
    );
}

#[test]
fn node_index_report_only_keeps_a_reopenable_index_and_writes_no_geometry() {
    let input = common::write_geometry_pbf("geometry-index-report-input");
    let output = output_dir("geometry-index-report-output");
    let scratch = output_dir("geometry-index-report-scratch");
    assert!(run_mmap_rank(&input, &output, &scratch, true, true).success());
    assert!(!output.exists(), "index report created geometry output");

    let children: Vec<_> = std::fs::read_dir(&scratch)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    assert_eq!(children.len(), 1);
    assert!(children[0].join("COMPLETE").is_file());
    let reopened =
        osm_pbf_parquet::mmap_rank_node_location::MmapRankNodeLocationStore::open_frozen(
            &children[0],
        )
        .unwrap();
    assert_eq!(reopened.stats().entries, 4);
    drop(reopened);
    std::fs::remove_dir_all(&scratch).unwrap();
}
