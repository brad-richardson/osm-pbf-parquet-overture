use clap::Parser;
use env_logger::{Builder, Env};

use osm_pbf_parquet::OsmPbfParquetResult;
use osm_pbf_parquet::cpu_executor::{
    CpuExecutor, TOKIO_IO_BLOCKING_THREADS, TOKIO_RUNTIME_THREADS,
};
use osm_pbf_parquet::geometry_pipeline::{
    GeometryArgs, NodeBackend, geometry_driver_with_executor,
};
use osm_pbf_parquet::inline_geometry::INLINE_PARQUET_FIELD_NAMES;

fn main() -> OsmPbfParquetResult<()> {
    Builder::from_env(Env::default().default_filter_or("info")).init();

    let args = GeometryArgs::parse();
    args.validate()?;
    println!("{args:?}");
    let telemetry_args = args.clone();
    let worker_threads = args.get_worker_threads();
    let cpu_executor = CpuExecutor::new(worker_threads)?;
    let driver_executor = cpu_executor.clone();

    // Host Tokio's single-thread I/O reactor and the ordered coordinator on one
    // Rayon worker. Nested fork/join work can still use every configured worker,
    // while background decode/Parquet jobs use the other N-1 whenever the
    // coordinator is active. The small blocking allowance is only for
    // object-store filesystem/DNS internals.
    let stats = cpu_executor.pool().install(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(TOKIO_IO_BLOCKING_THREADS)
            .thread_name("geometry-io")
            .enable_all()
            .build()?;
        runtime.block_on(geometry_driver_with_executor(args, driver_executor))
    })?;
    println!("{stats:?}");

    if let Ok(path) = std::env::var("BENCH_PHASES_JSON") {
        let mut phases = Vec::new();
        phases.push(format!(
            "    {{\"name\": \"relation_dependency_prescan\", \"measurement\": \"exclusive\", \"wall_s\": {:.6}, \"counters\": {{\"selected_relations\": {}, \"member_occurrences\": {}, \"unique_member_ways\": {}, \"nested_members_ignored\": {}, \"subarea_members_excluded\": {}, \"range_start\": {}, \"bytes_read\": {}, \"process_cpu_s\": {:.3}, \"process_read_bytes\": {}, \"process_written_bytes\": {}, \"process_major_faults\": {}}}}}",
            stats.relation_prescan_micros as f64 / 1_000_000.0,
            stats.selected_relations,
            stats.relation_member_occurrences,
            stats.relation_member_way_ids,
            stats.ignored_relation_members,
            stats.excluded_subarea_members,
            stats.relation_prescan_start_offset,
            stats.relation_prescan_bytes,
            stats.relation_prescan_resources.cpu_millis as f64 / 1000.0,
            stats.relation_prescan_resources.read_bytes,
            stats.relation_prescan_resources.written_bytes,
            stats.relation_prescan_resources.major_faults,
        ));
        phases.push(format!(
            "    {{\"name\": \"node_index_and_geometry_write\", \"measurement\": \"exclusive\", \"wall_s\": {:.6}, \"counters\": {{\"input_nodes\": {}, \"emitted_nodes\": {}, \"null_nodes\": {}, \"index_bytes\": {}, \"index_logical_file_bytes\": {}, \"index_peak_logical_file_bytes\": {}, \"index_growths\": {}, \"ordered_coordinator_wall_s\": {:.6}, \"process_cpu_s\": {:.3}, \"process_read_bytes\": {}, \"process_written_bytes\": {}, \"process_major_faults\": {}}}}}",
            stats.node_phase_micros as f64 / 1_000_000.0,
            stats.nodes,
            stats.emitted_nodes,
            stats.null_nodes,
            stats.node_index_allocated_bytes,
            stats.node_index_logical_file_bytes,
            stats.node_index_peak_logical_file_bytes,
            stats.node_index_growths,
            stats.node_ordered_micros as f64 / 1_000_000.0,
            stats.node_resources.cpu_millis as f64 / 1000.0,
            stats.node_resources.read_bytes,
            stats.node_resources.written_bytes,
            stats.node_resources.major_faults,
        ));
        phases.push(format!(
            "    {{\"name\": \"way_lookup_and_geometry_write\", \"measurement\": \"exclusive\", \"wall_s\": {:.6}, \"counters\": {{\"input_ways\": {}, \"emitted_ways\": {}, \"null_ways\": {}, \"line_strings\": {}, \"polygons\": {}, \"relation_member_ways\": {}, \"missing_relation_member_ways\": {}, \"input_refs\": {}, \"resolved_working_set_refs\": {}, \"missing_refs\": {}, \"parallel_prepare_wall_s\": {:.6}, \"ordered_coordinator_wall_s\": {:.6}, \"process_cpu_s\": {:.3}, \"process_read_bytes\": {}, \"process_written_bytes\": {}, \"process_major_faults\": {}}}}}",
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
            stats.way_parallel_prepare_micros as f64 / 1_000_000.0,
            stats.way_ordered_micros as f64 / 1_000_000.0,
            stats.way_resources.cpu_millis as f64 / 1000.0,
            stats.way_resources.read_bytes,
            stats.way_resources.written_bytes,
            stats.way_resources.major_faults,
        ));
        let slowest_relation_id = stats
            .relation_topology_slowest_relation_id
            .map(|id| id.to_string())
            .unwrap_or_else(|| "null".to_string());
        phases.push(format!(
            "    {{\"name\": \"relation_stream_and_topology_write\", \"measurement\": \"exclusive\", \"wall_s\": {:.6}, \"counters\": {{\"input_relations\": {}, \"relation_rows\": {}, \"topology_rows\": {}, \"cpu_workers\": {}, \"topology_window_rows\": {}, \"scheduled_jobs\": {}, \"peak_pending_rows\": {}, \"slowest_relation_id\": {}, \"slowest_relation_micros\": {}, \"relations_ge_100ms\": {}, \"null_relations\": {}, \"null_unclosed_linework\": {}, \"null_no_closed_rings\": {}, \"overlay_empty\": {}, \"polygon_relations\": {}, \"multipolygon_relations\": {}, \"input_lines\": {}, \"missing_member_geometries\": {}, \"line_joins\": {}, \"reversed_line_joins\": {}, \"stitched_rings\": {}, \"ring_repairs\": {}, \"first_level_groups\": {}, \"first_level_xors\": {}, \"second_level_xors\": {}, \"output_polygons\": {}, \"output_rings\": {}, \"output_vertices\": {}, \"wkb_bytes\": {}, \"lookup_decode_worker_s_total\": {:.6}, \"assembly_worker_s_total\": {:.6}, \"overlay_wkb_worker_s_total\": {:.6}, \"oldest_result_wait_wall_s\": {:.6}, \"ordered_write_wall_s\": {:.6}, \"snapshot_wall_s\": {:.6}, \"process_cpu_s\": {:.3}, \"process_read_bytes\": {}, \"process_written_bytes\": {}, \"process_major_faults\": {}, \"store_required_ways\": {}, \"store_present_ways\": {}, \"store_null_ways\": {}, \"store_missing_ways\": {}, \"store_coordinates\": {}, \"store_index_bytes\": {}, \"store_coordinate_bytes\": {}, \"store_logical_bytes\": {}, \"store_peak_logical_bytes\": {}}}}}",
            stats.relation_phase_micros as f64 / 1_000_000.0,
            stats.relations,
            stats.emitted_relations,
            stats.relation_topology_rows,
            stats.cpu_worker_threads,
            stats.relation_topology_chunk_rows,
            stats.relation_schedule_jobs,
            stats.relation_schedule_peak_rows,
            slowest_relation_id,
            stats.relation_topology_slowest_relation_micros,
            stats.relation_topology_relations_ge_100ms,
            stats.null_relations,
            stats.relation_null_unclosed_linework,
            stats.relation_null_no_closed_rings,
            stats.relation_overlay_empty,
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
            stats.relation_lookup_decode_worker_micros as f64 / 1_000_000.0,
            stats.relation_assembly_worker_micros as f64 / 1_000_000.0,
            stats.relation_overlay_wkb_worker_micros as f64 / 1_000_000.0,
            stats.relation_chunk_build_wall_micros as f64 / 1_000_000.0,
            stats.relation_ordered_write_micros as f64 / 1_000_000.0,
            stats.relation_snapshot_micros as f64 / 1_000_000.0,
            stats.relation_resources.cpu_millis as f64 / 1000.0,
            stats.relation_resources.read_bytes,
            stats.relation_resources.written_bytes,
            stats.relation_resources.major_faults,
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
        for (name, writer) in [
            ("node_arrow_parquet_writer", stats.node_writer),
            ("way_arrow_parquet_writer", stats.way_writer),
            ("relation_arrow_parquet_writer", stats.relation_writer),
        ] {
            let parquet_fields = INLINE_PARQUET_FIELD_NAMES
                .iter()
                .enumerate()
                .map(|(ordinal, field)| {
                    format!(
                        "\"{field}\":{{\"encode_worker_s_total\":{:.6},\"close_worker_s_total\":{:.6},\"peak_memory_bytes\":{},\"peak_in_progress_bytes\":{}}}",
                        writer.parquet_field_encode_micros[ordinal] as f64 / 1_000_000.0,
                        writer.parquet_field_close_micros[ordinal] as f64 / 1_000_000.0,
                        writer.parquet_field_peak_memory_bytes[ordinal],
                        writer.parquet_field_peak_in_progress_bytes[ordinal],
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            let mut phase = format!(
                "    {{\"name\": \"{name}\", \"measurement\": \"overlapping-components\", \"wall_s\": null, \"counters\": {{\"rows\": {}, \"row_append_sampled_rows\": {}, \"row_append_sample_wall_s\": {:.9}, \"row_append_sample_wall_s_max\": {:.9}, \"batches\": {}, \"batch_build_wall_s\": {:.6}, \"task_schedule_wait_wall_s_total\": {:.6}, \"task_schedule_wait_wall_s_max\": {:.6}, \"encode_wall_s_total\": {:.6}, \"row_group_assembly_wall_s_total\": {:.6}, \"object_store_drain_wall_s_total\": {:.6}, \"object_store_commit_wall_s_total\": {:.6}, \"driver_backpressure_wall_s\": {:.6}, \"close_wall_s_total\": {:.6}, \"peak_parquet_memory_bytes\": {}, \"peak_in_progress_parquet_bytes\": {}",
                writer.rows,
                writer.row_append_sampled_rows,
                writer.row_append_sample_nanos as f64 / 1_000_000_000.0,
                writer.row_append_sample_max_nanos as f64 / 1_000_000_000.0,
                writer.batches,
                writer.batch_build_micros as f64 / 1_000_000.0,
                writer.writer_task_schedule_wait_micros as f64 / 1_000_000.0,
                writer.writer_task_schedule_wait_max_micros as f64 / 1_000_000.0,
                writer.encode_await_micros as f64 / 1_000_000.0,
                writer.row_group_assembly_micros as f64 / 1_000_000.0,
                writer.object_store_drain_micros as f64 / 1_000_000.0,
                writer.object_store_commit_micros as f64 / 1_000_000.0,
                writer.driver_wait_micros as f64 / 1_000_000.0,
                writer.close_micros as f64 / 1_000_000.0,
                writer.peak_parquet_memory_bytes,
                writer.peak_in_progress_parquet_bytes,
            );
            phase.push_str(", \"parquet_fields\": {");
            phase.push_str(&parquet_fields);
            phase.push_str("}}}");
            phases.push(phase);
        }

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
        let relation_topology_backend =
            "\"i_overlay=8.0.0;i64-e7;ogc-evenodd;deterministic;not-jts-exact\"";
        let telemetry = format!(
            concat!(
                "{{\n",
                "  \"tool\": \"rust-geometry\",\n",
                "  \"profile\": \"complete\",\n",
                "  \"output_layout\": \"inline-id\",\n",
                "  \"geometry_rules\": \"all-node-way-geometry;all-relation-rows;boundary-multipolygon-depth0\",\n",
                "  \"relation_topology\": true,\n",
                "  \"relation_topology_backend\": {},\n",
                "  \"worker_threads\": {},\n",
                "  \"tokio_runtime_threads\": {},\n",
                "  \"tokio_io_blocking_threads\": {},\n",
                "  \"cpu_worker_threads\": {},\n",
                "  \"cpu_peak_owned_tasks\": {},\n",
                "  \"cpu_decode\": {{\"tasks\": {}, \"queue_wait_s_total\": {:.6}, \"run_s_total\": {:.6}}},\n",
                "  \"cpu_parquet\": {{\"tasks\": {}, \"queue_wait_s_total\": {:.6}, \"run_s_total\": {:.6}}},\n",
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
            relation_topology_backend,
            worker_threads,
            TOKIO_RUNTIME_THREADS,
            TOKIO_IO_BLOCKING_THREADS,
            stats.cpu_worker_threads,
            stats.cpu_peak_owned_tasks,
            stats.cpu_decode_tasks,
            stats.cpu_decode_queue_micros as f64 / 1_000_000.0,
            stats.cpu_decode_run_micros as f64 / 1_000_000.0,
            stats.cpu_parquet_tasks,
            stats.cpu_parquet_queue_micros as f64 / 1_000_000.0,
            stats.cpu_parquet_run_micros as f64 / 1_000_000.0,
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
