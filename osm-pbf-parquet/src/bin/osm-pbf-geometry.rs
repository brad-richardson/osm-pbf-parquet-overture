use clap::Parser;
use env_logger::{Builder, Env};

use osm_pbf_parquet::OsmPbfParquetResult;
use osm_pbf_parquet::geometry_pipeline::{GeometryArgs, NodeBackend, geometry_driver};

fn main() -> OsmPbfParquetResult<()> {
    Builder::from_env(Env::default().default_filter_or("info")).init();

    let args = GeometryArgs::parse();
    args.validate()?;
    println!("{args:?}");
    let telemetry_args = args.clone();
    let worker_threads = args.get_worker_threads();

    // `spawn_blocking` is shared by ordered PBF decode and owned Parquet column
    // encode. Bound it explicitly; borrowed way and topology fork/join work
    // uses the separately reported geometry pool at the same configured width.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .max_blocking_threads(worker_threads)
        .enable_all()
        .build()?;
    let stats = runtime.block_on(geometry_driver(args))?;
    println!("{stats:?}");

    if let Ok(path) = std::env::var("BENCH_PHASES_JSON") {
        let mut phases = Vec::new();
        if telemetry_args.relation_topology {
            phases.push(format!(
                "    {{\"name\": \"relation_dependency_prescan\", \"measurement\": \"exclusive\", \"wall_s\": {:.6}, \"counters\": {{\"selected_relations\": {}, \"member_occurrences\": {}, \"unique_member_ways\": {}, \"nested_members_ignored\": {}, \"subarea_members_excluded\": {}, \"range_start\": {}, \"bytes_read\": {}}}}}",
                stats.relation_prescan_micros as f64 / 1_000_000.0,
                stats.selected_relations,
                stats.relation_member_occurrences,
                stats.relation_member_way_ids,
                stats.ignored_relation_members,
                stats.excluded_subarea_members,
                stats.relation_prescan_start_offset,
                stats.relation_prescan_bytes,
            ));
        }
        phases.push(format!(
            "    {{\"name\": \"node_index_and_geometry_write\", \"measurement\": \"exclusive\", \"wall_s\": {:.6}, \"counters\": {{\"input_nodes\": {}, \"emitted_nodes\": {}, \"null_nodes\": {}, \"index_bytes\": {}, \"index_logical_file_bytes\": {}, \"index_peak_logical_file_bytes\": {}, \"index_growths\": {}}}}}",
            stats.node_phase_micros as f64 / 1_000_000.0,
            stats.nodes,
            stats.emitted_nodes,
            stats.null_nodes,
            stats.node_index_allocated_bytes,
            stats.node_index_logical_file_bytes,
            stats.node_index_peak_logical_file_bytes,
            stats.node_index_growths,
        ));
        phases.push(format!(
            "    {{\"name\": \"way_lookup_and_geometry_write\", \"measurement\": \"exclusive\", \"wall_s\": {:.6}, \"counters\": {{\"input_ways\": {}, \"emitted_ways\": {}, \"null_ways\": {}, \"line_strings\": {}, \"polygons\": {}, \"relation_member_ways\": {}, \"missing_relation_member_ways\": {}, \"input_refs\": {}, \"resolved_working_set_refs\": {}, \"missing_refs\": {}}}}}",
            stats.way_phase_micros as f64 / 1_000_000.0,
            stats.ways,
            stats.emitted_ways,
            stats.null_ways,
            stats.line_strings,
            stats.polygons,
            stats.relation_member_ways,
            stats.missing_relation_member_ways,
            stats.input_way_refs,
            stats.way_refs,
            stats.missing_way_refs,
        ));
        let slowest_relation_id = stats
            .relation_topology_slowest_relation_id
            .map(|id| id.to_string())
            .unwrap_or_else(|| "null".to_string());
        phases.push(format!(
            "    {{\"name\": \"relation_stream_and_topology_write\", \"measurement\": \"exclusive\", \"wall_s\": {:.6}, \"counters\": {{\"input_relations\": {}, \"relation_rows\": {}, \"topology_rows\": {}, \"geometry_workers\": {}, \"topology_chunk_rows\": {}, \"slowest_relation_id\": {}, \"slowest_relation_micros\": {}, \"relations_ge_100ms\": {}, \"null_relations\": {}, \"null_unclosed_linework\": {}, \"null_no_closed_rings\": {}, \"polygon_relations\": {}, \"multipolygon_relations\": {}, \"input_lines\": {}, \"missing_member_geometries\": {}, \"line_joins\": {}, \"reversed_line_joins\": {}, \"stitched_rings\": {}, \"ring_repairs\": {}, \"first_level_groups\": {}, \"first_level_xors\": {}, \"second_level_xors\": {}, \"output_polygons\": {}, \"output_rings\": {}, \"output_vertices\": {}, \"wkb_bytes\": {}, \"store_required_ways\": {}, \"store_present_ways\": {}, \"store_null_ways\": {}, \"store_missing_ways\": {}, \"store_coordinates\": {}, \"store_index_bytes\": {}, \"store_coordinate_bytes\": {}, \"store_logical_bytes\": {}, \"store_peak_logical_bytes\": {}}}}}",
            stats.relation_phase_micros as f64 / 1_000_000.0,
            stats.relations,
            stats.emitted_relations,
            stats.relation_topology_rows,
            stats.geometry_worker_threads,
            stats.relation_topology_chunk_rows,
            slowest_relation_id,
            stats.relation_topology_slowest_relation_micros,
            stats.relation_topology_relations_ge_100ms,
            stats.null_relations,
            stats.relation_null_unclosed_linework,
            stats.relation_null_no_closed_rings,
            stats.relation_polygons,
            stats.relation_multipolygons,
            stats.relation_input_lines,
            stats.relation_missing_way_geometries,
            stats.relation_line_joins,
            stats.relation_reversed_line_joins,
            stats.relation_rings,
            stats.relation_topology_ring_repairs,
            stats.relation_topology_first_level_groups,
            stats.relation_topology_first_level_xors,
            stats.relation_topology_second_level_xors,
            stats.relation_topology_output_polygons,
            stats.relation_topology_output_rings,
            stats.relation_topology_output_vertices,
            stats.relation_topology_wkb_bytes,
            stats.relation_store_required_ways,
            stats.relation_store_present_ways,
            stats.relation_store_null_ways,
            stats.relation_store_missing_ways,
            stats.relation_store_coordinates,
            stats.relation_store_index_file_bytes,
            stats.relation_store_coordinate_file_bytes,
            stats.relation_store_logical_file_bytes,
            stats.relation_store_peak_logical_file_bytes,
        ));

        let node_backend = match telemetry_args.node_backend {
            NodeBackend::Sparse => "sparse",
            NodeBackend::MmapRank => "mmap-rank",
        };
        let node_index_path = stats
            .node_index_path
            .as_ref()
            .map(|path| format!("{:?}", path.to_string_lossy()))
            .unwrap_or_else(|| "null".to_string());
        let relation_store_path = stats
            .relation_store_path
            .as_ref()
            .map(|path| format!("{:?}", path.to_string_lossy()))
            .unwrap_or_else(|| "null".to_string());
        let relation_topology_backend = if telemetry_args.relation_topology {
            "\"i_overlay=8.0.0;i64-e7;ogc-evenodd;deterministic;not-jts-exact\""
        } else {
            "null"
        };
        let telemetry = format!(
            concat!(
                "{{\n",
                "  \"tool\": \"rust-geometry\",\n",
                "  \"profile\": \"complete\",\n",
                "  \"output_layout\": \"inline-id\",\n",
                "  \"geometry_rules\": \"all-node-way-geometry;all-relation-rows;boundary-multipolygon-depth0-when-enabled\",\n",
                "  \"relation_topology\": {},\n",
                "  \"relation_topology_backend\": {},\n",
                "  \"worker_threads\": {},\n",
                "  \"tokio_blocking_threads\": {},\n",
                "  \"geometry_worker_threads\": {},\n",
                "  \"node_column_encode_threads\": {},\n",
                "  \"node_backend\": \"{}\",\n",
                "  \"node_memory_mb\": {},\n",
                "  \"expected_nodes\": {},\n",
                "  \"node_scratch_limit_gib\": {},\n",
                "  \"node_index_path\": {},\n",
                "  \"relation_scratch_limit_gib\": {},\n",
                "  \"keep_relation_store\": {},\n",
                "  \"relation_store_path\": {},\n",
                "  \"phases\": [\n",
                "{}\n",
                "  ],\n",
                "  \"total_wall_s\": {:.6}\n",
                "}}\n"
            ),
            telemetry_args.relation_topology,
            relation_topology_backend,
            worker_threads,
            worker_threads,
            stats.geometry_worker_threads,
            telemetry_args.node_column_encode_threads(),
            node_backend,
            telemetry_args.node_memory_mb,
            telemetry_args.expected_nodes,
            telemetry_args.node_scratch_limit_gb,
            node_index_path,
            telemetry_args.relation_scratch_limit_gb,
            telemetry_args.keep_relation_store,
            relation_store_path,
            phases.join(",\n"),
            stats.total_micros as f64 / 1_000_000.0,
        );
        std::fs::write(path, telemetry)?;
    }
    Ok(())
}
