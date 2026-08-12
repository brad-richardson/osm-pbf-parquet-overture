use clap::Parser;
use env_logger::{Builder, Env};

use osm_pbf_parquet::OsmPbfParquetResult;
use osm_pbf_parquet::geometry_pipeline::{
    GeometryArgs, GeometryOutputLayout, GeometryProfile, NodeBackend, SpatialCutStrategy,
    geometry_sidecar_driver,
};

fn main() -> OsmPbfParquetResult<()> {
    Builder::from_env(Env::default().default_filter_or("info")).init();

    let args = GeometryArgs::parse();
    args.validate()?;
    println!("{args:?}");
    let telemetry_args = args.clone();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.get_worker_threads())
        .enable_all()
        .build()?;
    let stats = runtime.block_on(geometry_sidecar_driver(args))?;
    println!("{stats:?}");
    if let Ok(path) = std::env::var("BENCH_PHASES_JSON") {
        let (profile, geometry_rules) = match telemetry_args.profile {
            GeometryProfile::Complete => {
                ("complete", "overture-tf-data-platform-ddb5b13b-node-way-v1")
            }
            GeometryProfile::OvertureBase if telemetry_args.experimental_relation_topology => (
                "overture-base",
                "overture-tf-data-platform-ddb5b13b-base-depth0-i-overlay-8.0.0-experimental-non-jts-exact",
            ),
            GeometryProfile::OvertureBase => (
                "overture-base",
                "overture-tf-data-platform-ddb5b13b-base-rule-anchors-depth0-v1",
            ),
        };
        let mut phases = Vec::new();
        if telemetry_args.profile == GeometryProfile::OvertureBase
            && !telemetry_args.node_index_report_only
        {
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
        if telemetry_args.spatial_cut_strategy == SpatialCutStrategy::NodeDensity {
            phases.push(format!(
                "    {{\"name\": \"spatial_node_density_prescan\", \"measurement\": \"exclusive\", \"wall_s\": {:.6}, \"counters\": {{\"logical_pbf_bytes_consumed\": {}, \"underlying_prefetch_bytes\": null, \"input_nodes\": {}, \"profile_emitted_nodes\": {}, \"estimated_inline_weight\": {}, \"histogram_bins\": {}, \"histogram_counters_saturated\": {}, \"requested_buckets\": {}, \"effective_nonempty_buckets\": {}, \"fell_back_to_equal_ranges\": {}}}}}",
                stats.spatial_density_prescan_micros as f64 / 1_000_000.0,
                stats.spatial_density_prescan_logical_bytes,
                stats.spatial_density_prescan_nodes,
                stats.spatial_density_prescan_emitted_nodes,
                stats.spatial_density_prescan_weight,
                telemetry_args.spatial_density_bins,
                stats.spatial_density_histogram_saturated,
                telemetry_args.spatial_buckets,
                stats.spatial_density_effective_buckets,
                stats.spatial_density_fell_back_to_equal_ranges,
            ));
        }
        if !telemetry_args.dependency_report_only {
            let node_phase_name = if telemetry_args.node_index_report_only {
                "node_index_build"
            } else {
                "node_index_and_geometry_write"
            };
            phases.push(format!(
                "    {{\"name\": \"{}\", \"measurement\": \"exclusive\", \"wall_s\": {:.6}, \"counters\": {{\"input_nodes\": {}, \"emitted_nodes\": {}, \"filtered_nodes\": {}, \"null_nodes\": {}, \"index_bytes\": {}, \"index_logical_file_bytes\": {}, \"index_peak_logical_file_bytes\": {}, \"index_growths\": {}}}}}",
                node_phase_name,
                stats.node_phase_micros as f64 / 1_000_000.0,
                stats.nodes,
                stats.emitted_nodes,
                stats.filtered_nodes,
                stats.null_nodes,
                stats.node_index_allocated_bytes,
                stats.node_index_logical_file_bytes,
                stats.node_index_peak_logical_file_bytes,
                stats.node_index_growths,
            ));
            if !telemetry_args.node_index_report_only {
                phases.push(format!(
                    "    {{\"name\": \"way_lookup_and_geometry_write\", \"measurement\": \"exclusive\", \"wall_s\": {:.6}, \"counters\": {{\"input_ways\": {}, \"emitted_ways\": {}, \"filtered_ways\": {}, \"null_ways\": {}, \"line_strings\": {}, \"polygons\": {}, \"relation_member_ways\": {}, \"missing_relation_member_ways\": {}, \"input_refs\": {}, \"resolved_working_set_refs\": {}, \"missing_refs\": {}}}}}",
                    stats.way_phase_micros as f64 / 1_000_000.0,
                    stats.ways,
                    stats.emitted_ways,
                    stats.filtered_ways,
                    stats.null_ways,
                    stats.line_strings,
                    stats.polygons,
                    stats.relation_member_ways,
                    stats.missing_relation_member_ways,
                    stats.input_way_refs,
                    stats.way_refs,
                    stats.missing_way_refs,
                ));
                if telemetry_args.experimental_relation_topology {
                    let slowest_relation_id = stats
                        .relation_topology_slowest_relation_id
                        .map(|id| id.to_string())
                        .unwrap_or_else(|| "null".to_string());
                    phases.push(format!(
                        "    {{\"name\": \"experimental_relation_topology_write\", \"measurement\": \"exclusive\", \"wall_s\": {:.6}, \"counters\": {{\"relation_rows\": {}, \"topology_workers\": {}, \"topology_chunk_relations\": {}, \"slowest_relation_id\": {}, \"slowest_relation_micros\": {}, \"relations_ge_100ms\": {}, \"null_relations\": {}, \"null_unclosed_linework\": {}, \"null_no_closed_rings\": {}, \"polygon_relations\": {}, \"multipolygon_relations\": {}, \"input_lines\": {}, \"missing_member_geometries\": {}, \"line_joins\": {}, \"reversed_line_joins\": {}, \"stitched_rings\": {}, \"ring_repairs\": {}, \"first_level_groups\": {}, \"first_level_xors\": {}, \"second_level_xors\": {}, \"output_polygons\": {}, \"output_rings\": {}, \"output_vertices\": {}, \"wkb_bytes\": {}, \"store_required_ways\": {}, \"store_present_ways\": {}, \"store_null_ways\": {}, \"store_missing_ways\": {}, \"store_coordinates\": {}, \"store_index_bytes\": {}, \"store_coordinate_bytes\": {}, \"store_logical_bytes\": {}, \"store_peak_logical_bytes\": {}}}}}",
                        stats.relation_phase_micros as f64 / 1_000_000.0,
                        stats.emitted_relations,
                        stats.relation_topology_worker_threads,
                        stats.relation_topology_chunk_relations,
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
                }
            }
        }
        if telemetry_args.output_layout == GeometryOutputLayout::InlineSpatial
            && !telemetry_args.dependency_report_only
            && !telemetry_args.node_index_report_only
        {
            phases.push(format!(
                "    {{\"name\": \"bounded_spatial_layout_write\", \"measurement\": \"included_in_type_write_phases\", \"wall_s\": null, \"counters\": {{\"buffer_budget_bytes\": {}, \"peak_buffered_rows\": {}, \"peak_approximate_retained_bytes\": {}, \"flushes\": {}, \"capacity_flushes\": {}, \"oversized_rows\": {}, \"writer_limit\": {}, \"ordinary_lane_eviction_risk\": {}, \"peak_active_writers\": {}, \"writer_opens\": {}, \"writer_reuses\": {}, \"writer_evictions\": {}, \"output_files\": {}, \"peak_arrow_pending_logical_bytes\": {}, \"peak_parquet_encoder_bytes\": {}, \"peak_encoded_row_group_bytes\": {}, \"multipart_part_bytes\": {}, \"multipart_concurrency_per_writer\": {}, \"estimated_multipart_buffer_bytes\": {}, \"overflow_rows\": {}, \"overflow_approximate_retained_bytes\": {}}}}}",
                telemetry_args.spatial_buffer_mb.saturating_mul(1024 * 1024),
                stats.spatial_buffer_peak_rows,
                stats.spatial_buffer_peak_bytes,
                stats.spatial_buffer_flushes,
                stats.spatial_buffer_capacity_flushes,
                stats.spatial_buffer_oversized_rows,
                telemetry_args.spatial_active_writers,
                telemetry_args.spatial_active_writers < telemetry_args.spatial_buckets,
                stats.spatial_writer_peak_active,
                stats.spatial_writer_opens,
                stats.spatial_writer_reuses,
                stats.spatial_writer_evictions,
                stats.spatial_writer_files,
                stats.spatial_writer_peak_arrow_pending_bytes,
                stats.spatial_writer_peak_parquet_bytes,
                stats.spatial_writer_peak_encoded_row_group_bytes,
                10 * 1024 * 1024,
                2,
                stats.spatial_writer_estimated_multipart_buffer_bytes,
                stats.spatial_overflow_rows,
                stats.spatial_overflow_bytes,
            ));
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
        let relation_topology_backend = if telemetry_args.experimental_relation_topology {
            "\"i_overlay=8.0.0;i64-e7;ogc-evenodd;deterministic;not-jts-exact\""
        } else {
            "null"
        };
        let telemetry = format!(
            concat!(
                "{{\n",
                "  \"tool\": \"rust-geometry\",\n",
                "  \"profile\": \"{}\",\n",
                "  \"output_layout\": \"{}\",\n",
                "  \"spatial_buckets\": {},\n",
                "  \"spatial_buffer_mb\": {},\n",
                "  \"spatial_cut_strategy\": \"{}\",\n",
                "  \"spatial_density_bins\": {},\n",
                "  \"spatial_active_writers\": {},\n",
                "  \"geometry_rules\": \"{}\",\n",
                "  \"dependency_report_only\": {},\n",
                "  \"node_index_report_only\": {},\n",
                "  \"experimental_relation_topology\": {},\n",
                "  \"relation_topology_backend\": {},\n",
                "  \"worker_threads\": {},\n",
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
            profile,
            match telemetry_args.output_layout {
                GeometryOutputLayout::Sidecar => "sidecar",
                GeometryOutputLayout::InlineId => "inline-id",
                GeometryOutputLayout::InlineSpatial => "inline-spatial",
            },
            telemetry_args.spatial_buckets,
            telemetry_args.spatial_buffer_mb,
            match telemetry_args.spatial_cut_strategy {
                SpatialCutStrategy::Equal => "equal",
                SpatialCutStrategy::NodeDensity => "node-density",
            },
            telemetry_args.spatial_density_bins,
            telemetry_args.spatial_active_writers,
            geometry_rules,
            telemetry_args.dependency_report_only,
            telemetry_args.node_index_report_only,
            telemetry_args.experimental_relation_topology,
            relation_topology_backend,
            telemetry_args.get_worker_threads(),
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
