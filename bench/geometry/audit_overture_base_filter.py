#!/usr/bin/env python3
"""Audit Rust Overture Base filtering against a local tf-data-platform checkout.

For every top-level TagRule and NestedTagRule, the audit covers all declared
outer values. For every CompoundRule, it exhaustively evaluates finite tag
equivalence classes and geometry types using Spark-style three-valued boolean
logic. Every assignment for which both the source rule and broad ingest filter
can match must pass the Rust tight predicate.

The Overture checkout is read only. Generated Rust source is sent to rustc over
stdin, and the resulting probe binary lives in a temporary directory.
"""

from __future__ import annotations

import argparse
import ast
import itertools
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path


SOURCES = [
    ("infrastructure", "infrastructure_rules.py", "INFRASTRUCTURE_RULES", 47),
    ("land_use", "land_use_rules.py", "LAND_USE_RULES", 58),
    ("land", "land_rules.py", "LAND_RULES", 21),
    ("water", "water_rules.py", "WATER_RULES", 26),
]

GEOMETRIES = [
    "ST_Point",
    "ST_LineString",
    "ST_Polygon",
    "ST_MultiPolygon",
    "ST_GeometryCollection",
]

NULL = object()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Check the Rust tight Overture Base predicate against the rule ASTs "
            "in a local tf-data-platform checkout."
        )
    )
    parser.add_argument(
        "--tf-data-platform",
        type=Path,
        default=None,
        help=(
            "path to a local tf-data-platform checkout "
            "(defaults to $TF_DATA_PLATFORM; there is no built-in path)"
        ),
    )
    return parser


def resolve_checkout(checkout: Path | None) -> Path:
    if checkout is not None:
        return checkout.resolve()
    from_environment = os.environ.get("TF_DATA_PLATFORM")
    if from_environment:
        return Path(from_environment).resolve()
    raise SystemExit(
        "no tf-data-platform checkout given: set TF_DATA_PLATFORM or pass "
        "--tf-data-platform /path/to/tf-data-platform"
    )


def tri_and(left, right):
    if left is False or right is False:
        return False
    if left is NULL or right is NULL:
        return NULL
    return True


def tri_or(left, right):
    if left is True or right is True:
        return True
    if left is NULL or right is NULL:
        return NULL
    return False


def tag_key(node: ast.AST) -> str | None:
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "tag"
        and len(node.args) == 1
        and isinstance(node.args[0], ast.Constant)
    ):
        return node.args[0].value
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and isinstance(node.func.value, ast.Name)
        and node.func.value.id == "F"
        and node.func.attr == "lower"
        and len(node.args) == 1
    ):
        return tag_key(node.args[0])
    return None


def eval_expr(node: ast.AST, tags: dict[str, str], geometry: str):
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, (ast.List, ast.Tuple)):
        return [eval_expr(item, tags, geometry) for item in node.elts]
    if isinstance(node, ast.BinOp):
        left = eval_expr(node.left, tags, geometry)
        right = eval_expr(node.right, tags, geometry)
        if isinstance(node.op, ast.BitAnd):
            return tri_and(left, right)
        if isinstance(node.op, ast.BitOr):
            return tri_or(left, right)
        raise AssertionError(ast.dump(node.op))
    if isinstance(node, ast.Compare):
        assert len(node.ops) == len(node.comparators) == 1
        left = eval_expr(node.left, tags, geometry)
        right = eval_expr(node.comparators[0], tags, geometry)
        if left is NULL or right is NULL:
            return NULL
        op = node.ops[0]
        if isinstance(op, ast.Eq):
            return left == right
        if isinstance(op, ast.NotEq):
            return left != right
        if isinstance(op, ast.Lt):
            return left < right
        raise AssertionError(ast.dump(op))
    if isinstance(node, ast.Call):
        if isinstance(node.func, ast.Name):
            if node.func.id == "tag":
                return tags.get(ast.literal_eval(node.args[0]), NULL)
            if node.func.id == "geom_type":
                return geometry
        if isinstance(node.func, ast.Attribute):
            method = node.func.attr
            if isinstance(node.func.value, ast.Name) and node.func.value.id == "F":
                if method == "lower":
                    value = eval_expr(node.args[0], tags, geometry)
                    return NULL if value is NULL else value.lower()
                if method == "expr":
                    # Zero represents a possible small-area geometry. Treating
                    # the opaque expression this way can only add parity cases.
                    return 0
                raise AssertionError(ast.dump(node))

            receiver = eval_expr(node.func.value, tags, geometry)
            if method == "isin":
                if receiver is NULL:
                    return NULL
                values = eval_expr(node.args[0], tags, geometry)
                return receiver in values
            if method == "isNull":
                return receiver is NULL
            if method == "isNotNull":
                return receiver is not NULL
            if method == "like":
                if receiver is NULL:
                    return NULL
                pattern = ast.literal_eval(node.args[0])
                assert pattern.startswith("%") and pattern.endswith("%")
                return pattern.strip("%") in receiver
        raise AssertionError(ast.dump(node))
    raise AssertionError(ast.dump(node))


def literal_domains(condition: ast.AST) -> dict[str, list[str | None]]:
    domains: dict[str, set[str]] = {}
    for node in ast.walk(condition):
        if isinstance(node, ast.Compare):
            key = tag_key(node.left)
            if key is not None and isinstance(node.comparators[0], ast.Constant):
                value = node.comparators[0].value
                if isinstance(value, str):
                    domains.setdefault(key, set()).add(value)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            key = tag_key(node.func.value)
            if key is not None:
                domains.setdefault(key, set())
                if node.func.attr == "isin" and node.args:
                    for value in ast.literal_eval(node.args[0]):
                        domains[key].add(value)

    result: dict[str, list[str | None]] = {}
    for key, values in domains.items():
        domain: list[str | None] = [None, "", "__other__"]
        for value in sorted(values):
            domain.append(value)
            upper = value.upper()
            if upper != value:
                domain.append(upper)
        result[key] = list(dict.fromkeys(domain))
    return result


def top_level_rules(
    tf_base: Path, filename: str, variable: str
) -> list[ast.Call]:
    tree = ast.parse((tf_base / filename).read_text())
    assignment = next(
        node
        for node in tree.body
        if isinstance(node, ast.Assign)
        and any(
            isinstance(target, ast.Name) and target.id == variable
            for target in node.targets
        )
    )
    assert isinstance(assignment.value, ast.List)
    return assignment.value.elts


def rust_tags(tags: tuple[tuple[str, str], ...]) -> str:
    return ", ".join(
        f"({json.dumps(key)}, {json.dumps(value)})" for key, value in tags
    )


def rule_cases(rule: ast.Call) -> list[tuple[tuple[str, str], ...]]:
    assert isinstance(rule.func, ast.Name)
    kind = rule.func.id
    keywords = {item.arg: item.value for item in rule.keywords}
    if kind in {"TagRule", "NestedTagRule"}:
        key = ast.literal_eval(keywords["tag"])
        if "equals" in keywords:
            values = [ast.literal_eval(keywords["equals"])]
        elif "in_values" in keywords:
            values = ast.literal_eval(keywords["in_values"])
        elif "not_null" in keywords:
            values = ["", "__other__"]
        elif "not_equals" in keywords:
            excluded = ast.literal_eval(keywords["not_equals"])
            values = ["", "__other__"]
            assert excluded not in values
        else:
            raise AssertionError(f"unhandled outer rule: {ast.unparse(rule)}")
        return [((key, value),) for value in values]

    assert kind == "CompoundRule"
    condition = keywords["condition"].body
    domains = literal_domains(condition)
    keys = sorted(domains)
    cases: set[tuple[tuple[str, str], ...]] = set()
    for values in itertools.product(*(domains[key] for key in keys)):
        tags = {key: value for key, value in zip(keys, values) if value is not None}
        for geometry in GEOMETRIES:
            if eval_expr(condition, tags, geometry) is True:
                cases.add(tuple(sorted(tags.items())))
                break
    assert cases, ast.unparse(condition)
    return sorted(cases)


def generate_rust(tf_base: Path, rust_module: Path) -> tuple[str, int, int]:
    lines = [
        "#[allow(dead_code)]",
        f"#[path = {json.dumps(str(rust_module))}] mod filter;",
        "use filter::{broad_base_theme_candidates, tight_base_theme_candidates};",
        "fn main() {",
        "let mut checked_rules: usize = 0;",
        "let mut checked_cases: usize = 0;",
    ]
    total_rules = 0
    total_cases = 0

    for theme, filename, variable, expected_count in SOURCES:
        rules = top_level_rules(tf_base, filename, variable)
        assert len(rules) == expected_count, (filename, len(rules), expected_count)
        for index, rule in enumerate(rules, 1):
            cases = rule_cases(rule)
            total_rules += 1
            total_cases += len(cases)
            lines.append("{")
            lines.append("let mut broad_matches: usize = 0;")
            for tags in cases:
                tag_source = rust_tags(tags)
                label = f"{theme} rule {index}: {ast.unparse(rule.func)}"
                failure = json.dumps(
                    f"tight false-negative: {label}, tags={{:?}}"
                )
                lines.extend(
                    [
                        f"let tags = [{tag_source}];",
                        "let broad = broad_base_theme_candidates(tags);",
                        "let tight = tight_base_theme_candidates(tags);",
                        f"if broad.{theme} {{",
                        "broad_matches += 1; checked_cases += 1;",
                        f"assert!(tight.{theme}, {failure}, tags);",
                        "}",
                        "assert!(!tight.infrastructure || broad.infrastructure);",
                        "assert!(!tight.land_use || broad.land_use);",
                        "assert!(!tight.land || broad.land);",
                        "assert!(!tight.water || broad.water);",
                    ]
                )
            lines.append(
                "assert!(broad_matches > 0, "
                + json.dumps(
                    f"source rule has no broad-reachable corpus case: {theme} #{index}"
                )
                + ");"
            )
            lines.append("checked_rules += 1;")
            lines.append("}")

    lines.extend(
        [
            f"assert_eq!(checked_rules, {total_rules});",
            (
                'println!("checked {checked_rules} rules across '
                '{checked_cases} broad-reachable matching cases");'
            ),
            "}",
        ]
    )
    return "\n".join(lines), total_rules, total_cases


def validate_paths(
    parser: argparse.ArgumentParser, checkout: Path
) -> tuple[Path, Path]:
    tf_base = checkout / "overture_base" / "overture_base"
    missing_rules = [
        str(tf_base / filename)
        for _, filename, _, _ in SOURCES
        if not (tf_base / filename).is_file()
    ]
    if missing_rules:
        parser.error(
            "tf-data-platform checkout is missing expected rule files: "
            + ", ".join(missing_rules)
        )

    repo_root = Path(__file__).resolve().parents[2]
    rust_module = repo_root / "osm-pbf-parquet" / "src" / "overture_base_filter.rs"
    if not rust_module.is_file():
        parser.error(f"Rust filter module not found: {rust_module}")
    return tf_base, rust_module


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    tf_base, rust_module = validate_paths(
        parser, resolve_checkout(args.tf_data_platform)
    )
    source, total_rules, generated_cases = generate_rust(tf_base, rust_module)

    try:
        with tempfile.TemporaryDirectory(prefix="overture-base-filter-audit-") as temp:
            binary = Path(temp) / "rule-parity"
            compile_result = subprocess.run(
                [
                    "rustc",
                    "--edition=2024",
                    "-D",
                    "warnings",
                    "-o",
                    str(binary),
                    "-",
                ],
                input=source,
                text=True,
                capture_output=True,
                check=False,
            )
            if compile_result.returncode:
                sys.stderr.write(compile_result.stdout)
                sys.stderr.write(compile_result.stderr)
                return compile_result.returncode

            run_result = subprocess.run(
                [str(binary)], text=True, capture_output=True, check=False
            )
            if run_result.returncode:
                sys.stderr.write(run_result.stdout)
                sys.stderr.write(run_result.stderr)
                return run_result.returncode
    except FileNotFoundError as error:
        sys.stderr.write(f"required command not found: {error.filename}\n")
        return 127

    print(run_result.stdout.strip())
    print(
        f"AST inventory: {total_rules} rules, "
        f"{generated_cases} generated matching assignments"
    )
    print(f"tf-data-platform rules: {tf_base}")
    print(f"Rust predicate: {rust_module}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
