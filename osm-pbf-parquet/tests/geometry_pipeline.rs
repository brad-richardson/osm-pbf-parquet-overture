//! End-to-end contract checks for the dedicated geometry-sidecar binary.

mod common;

use std::fs::File;
use std::path::{Path, PathBuf};
use std::process::Command;

use arrow_array::{Array, BinaryArray, Int64Array, ListArray};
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
    let stats_path = telemetry.with_extension("stats.txt");
    let stats_file = std::fs::File::create(&stats_path).expect("failed to create stats capture");
    Command::new(env!("CARGO_BIN_EXE_osm-pbf-geometry"))
        .stdout(stats_file)
        .arg("--input")
        .arg(input)
        .arg("--output")
        .arg(output)
        .arg("--output-layout")
        .arg(layout)
        .arg("--profile")
        .arg("overture-base")
        .arg("--relation-topology")
        .arg("--relation-scratch-dir")
        .arg(scratch)
        .arg("--relation-scratch-limit-gb")
        .arg("1")
        .arg("--worker-threads")
        .arg(worker_threads.to_string())
        // Sized for the 40,000-node fixture. The previous 1 MB was sized for a
        // four-node fixture and is not itself under test here.
        .arg("--node-memory-mb")
        .arg("64")
        .env("BENCH_PHASES_JSON", telemetry)
        .status()
        .expect("failed to run relation topology")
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
fn base_relation_topology_emits_valid_and_null_rows() {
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

/// Every output file's bytes, keyed by path relative to the output root.
///
/// Byte-identity across concurrency is the premise the whole validation
/// methodology rests on: outputs are compared against DuckDB and Sedona
/// oracles, and a run whose bytes depend on scheduling cannot be compared
/// against anything. Until this test existed, that property was only ever
/// checked by hand.
fn output_bytes(root: &Path) -> Vec<(String, Vec<u8>)> {
    fn walk(dir: &Path, root: &Path, into: &mut Vec<(String, Vec<u8>)>) {
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .expect("failed to read output directory")
            .map(|entry| entry.expect("failed to read output entry").path())
            .collect();
        entries.sort();
        for path in entries {
            if path.is_dir() {
                walk(&path, root, into);
            } else {
                let relative = path
                    .strip_prefix(root)
                    .expect("output file lives under its root")
                    .to_string_lossy()
                    .into_owned();
                into.push((
                    relative,
                    std::fs::read(&path).expect("failed to read output"),
                ));
            }
        }
    }
    let mut files = Vec::new();
    walk(root, root, &mut files);
    assert!(
        !files.is_empty(),
        "no output files under {}",
        root.display()
    );
    files
}

fn assert_same_bytes(left: &Path, right: &Path, what: &str) {
    let (a, b) = (output_bytes(left), output_bytes(right));
    assert_eq!(
        a.iter().map(|(name, _)| name).collect::<Vec<_>>(),
        b.iter().map(|(name, _)| name).collect::<Vec<_>>(),
        "{what}: output file sets differ"
    );
    for ((name, left_bytes), (_, right_bytes)) in a.iter().zip(&b) {
        assert_eq!(
            left_bytes.len(),
            right_bytes.len(),
            "{what}: {name} differs in length"
        );
        assert!(left_bytes == right_bytes, "{what}: {name} differs in bytes");
    }
}

/// One point in the concurrency matrix. Every knob that can change how work is
/// scheduled belongs here, because output bytes must not depend on any of them.
#[derive(Clone, Copy, Debug)]
struct ConcurrencyConfig {
    decode_concurrency: usize,
    worker_threads: usize,
    parallel_way_resolve: bool,
}

fn run_with_decode_concurrency(
    input: &Path,
    output: &Path,
    layout: &str,
    config: ConcurrencyConfig,
) -> std::process::ExitStatus {
    Command::new(env!("CARGO_BIN_EXE_osm-pbf-geometry"))
        .arg("--input")
        .arg(input)
        .arg("--output")
        .arg(output)
        .arg("--output-layout")
        .arg(layout)
        .arg("--decode-concurrency")
        .arg(config.decode_concurrency.to_string())
        // Force batch and file rotation on a fixture small enough to run in a
        // test, so those boundaries are actually covered.
        .arg("--record-batch-target-mb")
        .arg("1")
        .arg("--file-target-mb")
        .arg("1")
        // Parquet closes a row group on the first batch that reaches this
        // count, so a limit that is not a multiple of the batch row count
        // makes row-group boundaries depend on batch boundaries. Without it
        // the comparison cannot see a change in batching at all.
        .arg("--max-row-group-count")
        .arg("50000")
        .arg("--worker-threads")
        .arg(config.worker_threads.to_string())
        .args(if config.parallel_way_resolve {
            [].as_slice()
        } else {
            ["--no-parallel-way-resolve"].as_slice()
        })
        .arg("--node-memory-mb")
        .arg("64")
        .status()
        .expect("failed to run geometry binary")
}

#[test]
fn output_bytes_do_not_depend_on_concurrency() {
    let input = common::write_large_geometry_pbf("geometry-determinism-input", 12, 40_000);
    // The strictly sequential point is the reference every other point must
    // reproduce. The rest vary decode concurrency, the way-phase pool width, and
    // whether the way fan-out runs at all -- the last of which had no coverage
    // here at all, despite being the most intricate concurrency in the tree.
    let reference_config = ConcurrencyConfig {
        decode_concurrency: 1,
        worker_threads: 1,
        parallel_way_resolve: false,
    };
    let variants = [
        ConcurrencyConfig {
            decode_concurrency: 8,
            worker_threads: 4,
            parallel_way_resolve: false,
        },
        ConcurrencyConfig {
            decode_concurrency: 1,
            worker_threads: 1,
            parallel_way_resolve: true,
        },
        ConcurrencyConfig {
            decode_concurrency: 8,
            worker_threads: 4,
            parallel_way_resolve: true,
        },
        ConcurrencyConfig {
            decode_concurrency: 3,
            worker_threads: 7,
            parallel_way_resolve: true,
        },
    ];

    for layout in ["sidecar", "inline-id"] {
        let reference = output_dir(&format!("geometry-determinism-{layout}-reference"));
        assert!(run_with_decode_concurrency(&input, &reference, layout, reference_config).success());

        let node_files = output_bytes(&reference)
            .into_iter()
            .filter(|(name, _)| name.contains("type=node"))
            .count();
        assert!(
            node_files > 1,
            "{layout}: fixture produced {node_files} node file(s); it must rotate for this test to mean anything"
        );

        for (index, config) in variants.iter().enumerate() {
            let variant = output_dir(&format!("geometry-determinism-{layout}-variant-{index}"));
            assert!(
                run_with_decode_concurrency(&input, &variant, layout, *config).success(),
                "{layout}: {config:?} failed to run"
            );
            assert_same_bytes(&reference, &variant, &format!("{layout} {config:?}"));
        }
    }
}

#[test]
fn relation_topology_output_bytes_do_not_depend_on_workers() {
    // 10,000 relations: 39 chunk boundaries at RELATION_TOPOLOGY_CHUNK_RELATIONS
    // = 256, and two writer cycles at relation_index % 4096. The two-relation
    // fixture crossed neither, so it passed against an implementation that
    // reversed chunk order or dropped every chunk after the first.
    let input =
        common::write_large_relation_topology_pbf("geometry-determinism-relation-input", 10_000);
    let serial = output_dir("geometry-determinism-relation-serial");
    let parallel = output_dir("geometry-determinism-relation-parallel");
    let serial_scratch = output_dir("geometry-determinism-relation-scratch-serial");
    let parallel_scratch = output_dir("geometry-determinism-relation-scratch-parallel");
    let serial_telemetry = output_dir("geometry-determinism-relation-serial.json");
    let parallel_telemetry = output_dir("geometry-determinism-relation-parallel.json");

    assert!(
        run_relation_topology(&input, &serial, &serial_scratch, &serial_telemetry, 1).success()
    );
    assert!(
        run_relation_topology(&input, &parallel, &parallel_scratch, &parallel_telemetry, 8)
            .success()
    );
    assert_same_bytes(&serial, &parallel, "relation topology");

    // WHAT THIS TEST CAN AND CANNOT CATCH. It compares one run against another,
    // so both legs execute the same code: a *deterministic* defect corrupts both
    // identically and the comparison still succeeds. Verified -- replacing
    // `chunks` with `rchunks`, which reverses relation output order outright,
    // passes. Only *concurrency-dependent* defects are in scope, and those it
    // does catch: collecting chunk results in completion order instead of
    // indexed order fails here.
    //
    // Catching deterministic reordering needs a different instrument: a golden
    // output, or an assertion that relation IDs ascend in the written file.
    //
    // Non-vacuity witnesses: without these the test silently degrades the next
    // time the fixture or the chunk size changes.
    let emitted = relations_emitted(&serial_telemetry);
    assert!(
        emitted > 4_096,
        "fixture emitted {emitted} relations; it must exceed the 256-relation chunk \
         size and the 4096-relation writer cycle for this test to mean anything"
    );
}

/// Reads `emitted_relations` out of the captured run statistics.
///
/// The BENCH_PHASES_JSON telemetry records configuration, not results, so the
/// witness has to come from the stats the run prints on stdout.
fn relations_emitted(telemetry: &Path) -> u64 {
    let stats_path = telemetry.with_extension("stats.txt");
    let text = std::fs::read_to_string(&stats_path).expect("failed to read captured stats");
    let marker = "emitted_relations: ";
    let start = text.find(marker).expect("stats lack emitted_relations") + marker.len();
    text[start..]
        .trim_start()
        .split(|c: char| !c.is_ascii_digit())
        .next()
        .expect("emitted_relations is not a number")
        .parse()
        .expect("emitted_relations is not a number")
}
