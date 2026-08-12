#!/usr/bin/env python3
"""Focused tests for bounded inline-layout correctness evaluation."""

from __future__ import annotations

import importlib.util
import os
from pathlib import Path
import shutil
import sys
import tempfile
import unittest


MODULE_PATH = Path(__file__).with_name("evaluate_inline_layouts.py")
SPEC = importlib.util.spec_from_file_location("evaluate_inline_layouts", MODULE_PATH)
assert SPEC is not None and SPEC.loader is not None
evaluator = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = evaluator
SPEC.loader.exec_module(evaluator)


def duckdb_executable() -> Path | None:
    candidate = os.environ.get("DUCKDB_BIN") or shutil.which("duckdb")
    if candidate is None:
        return None
    path = Path(candidate)
    return path.resolve() if path.is_file() and os.access(path, os.X_OK) else None


class SamplePlanTest(unittest.TestCase):
    def test_small_partition_selects_every_row(self) -> None:
        plan = evaluator.sample_plan(12, 100, 7)
        self.assertEqual(plan["predicate"], "true")
        self.assertIsNone(plan["threshold_exclusive"])
        self.assertEqual(plan["expected_fraction"], 1.0)

    def test_large_partition_has_stable_bounded_threshold(self) -> None:
        plan = evaluator.sample_plan(1_000_000, 10_000, 7)
        self.assertEqual(plan, evaluator.sample_plan(1_000_000, 10_000, 7))
        self.assertEqual(plan["expected_fraction"], 0.01)
        self.assertIn("hash(id, 7::UBIGINT)", plan["predicate"])
        self.assertLess(plan["threshold_exclusive"], evaluator.HASH_SPACE)


@unittest.skipUnless(duckdb_executable(), "DuckDB CLI is not available")
class ScalableCorrectnessFixtureTest(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(
            prefix="osm-inline-evaluator-test."
        )
        self.root = Path(self.temporary.name)
        self.db = evaluator.DuckDB(
            duckdb_executable(), 2, "512MB", self.root / "duckdb-temp"
        )
        self.db.temp_directory.mkdir()

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def write_fixture(self, label: str, *, corrupt: bool) -> list[Path]:
        directory = self.root / label / "type=way"
        directory.mkdir(parents=True)
        path = directory / "way_0000.parquet"
        user = "CASE WHEN id = 2 THEN 'changed' ELSE 'user-' || id END"
        geometry = (
            "CASE WHEN id = 3 THEN encode('changed-geometry') "
            "ELSE encode('geometry-' || id) END"
        )
        xmax = "CASE WHEN id = 4 THEN id + 10.0 ELSE id + 0.5 END"
        if not corrupt:
            user = "'user-' || id"
            geometry = "encode('geometry-' || id)"
            xmax = "id + 0.5"
        order = "DESC" if label != "id" else "ASC"
        self.db.query(f"""
            COPY (
                SELECT
                    id::BIGINT AS id,
                    map(['name'], ['row-' || id]) AS tags,
                    NULL::DOUBLE AS lat,
                    NULL::DOUBLE AS lon,
                    NULL::BIGINT[] AS nds,
                    NULL::VARCHAR[] AS members,
                    (100 + id)::BIGINT AS changeset,
                    TIMESTAMP '2020-01-01' + id * INTERVAL 1 SECOND
                        AS "timestamp",
                    id::INTEGER AS uid,
                    {user} AS "user",
                    1::INTEGER AS version,
                    true AS visible,
                    {geometry} AS geometry,
                    struct_pack(
                        xmin := id::DOUBLE,
                        ymin := id::DOUBLE,
                        xmax := {xmax},
                        ymax := id + 0.5
                    ) AS bbox
                FROM range(1, 7) AS rows(id)
                ORDER BY id {order}
            ) TO {evaluator.quote(path)} (FORMAT PARQUET);
            SELECT true AS written;
        """)
        return [path]

    def test_fingerprints_and_exact_sample_cover_raw_wkb_and_bbox(self) -> None:
        id_files = self.write_fixture("id", corrupt=False)
        good_files = self.write_fixture("spatial-good", corrupt=False)
        bad_files = self.write_fixture("spatial-bad", corrupt=True)

        good = evaluator.correctness(
            self.db,
            id_files,
            good_files,
            "way",
            mode="scalable",
            sample_rows=100,
            sample_seed=11,
        )
        self.assertTrue(good["match"])
        self.assertTrue(good["signatures_match"])
        self.assertEqual(
            good["sampled_keyed_comparison"]["comparison"]["id_sample_rows"],
            6,
        )
        exact = evaluator.correctness(
            self.db, id_files, good_files, "way"
        )
        self.assertEqual(exact["mode"], "exact")
        self.assertTrue(exact["global_uniqueness_checked"])
        self.assertTrue(exact["match"])
        self.assertFalse(any(exact["exact_keyed_comparison"].values()))

        bad = evaluator.correctness(
            self.db,
            id_files,
            bad_files,
            "way",
            mode="scalable",
            sample_rows=100,
            sample_seed=11,
        )
        comparison = bad["sampled_keyed_comparison"]["comparison"]
        self.assertFalse(bad["match"])
        self.assertFalse(bad["signatures_match"])
        self.assertEqual(comparison["raw_column_mismatches"], 1)
        self.assertEqual(comparison["geometry_mismatches"], 1)
        self.assertEqual(comparison["spatial_bounds_mismatches"], 1)
        self.assertEqual(comparison["missing_from_id"], 0)
        self.assertEqual(comparison["missing_from_spatial"], 0)


if __name__ == "__main__":
    unittest.main()
