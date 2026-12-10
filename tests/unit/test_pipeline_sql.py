"""Static governance and structure checks for Lakeflow pipeline SQL files."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PIPELINES_DIR = ROOT / "src" / "ecommerce" / "pipelines"
PIPELINE_YML = ROOT / "resources" / "ecom_pipeline.yml"

DATASET_RE = re.compile(
    r"CREATE\s+OR\s+REFRESH\s+(STREAMING\s+TABLE|MATERIALIZED\s+VIEW)\s+"
    r"((?:bronze|silver|gold|ops)\.[a-z0-9_]+)\b(.*?);[ \t]*(?:\n|$)",
    re.IGNORECASE | re.DOTALL,
)


def _pipeline_sql_files():
    return sorted(
        p for p in PIPELINES_DIR.rglob("*.sql") if not p.name.endswith("_tags.sql")
    )


def _strip_sql_comments(text: str) -> str:
    return re.sub(r"--[^\n]*", "", text)


def _all_datasets():
    datasets = []
    for path in _pipeline_sql_files():
        text = path.read_text()
        for match in DATASET_RE.finditer(text):
            kind = re.sub(r"\s+", " ", match.group(1).upper())
            datasets.append((path, kind, match.group(2), match.group(3)))
    return datasets


def test_no_alter_statements_in_pipeline_libraries():
    for path in _pipeline_sql_files():
        text = path.read_text()
        assert not re.search(r"^\s*ALTER\s+", text, re.IGNORECASE | re.MULTILINE), (
            f"{path.name} contains ALTER DDL, which is not allowed in pipeline source"
        )


def test_pipeline_sql_uses_dynamic_parameters():
    yml = PIPELINE_YML.read_text()
    assert "catalog: ${var.catalog}" in yml
    assert "landing_root: ${var.landing_root}" in yml

    for path in _pipeline_sql_files():
        code = _strip_sql_comments(path.read_text())
        # Centralized UC policy routines (MASK / WITH ROW FILTER) must be 3-part names;
        # every table/view dataset and volume path must remain catalog-agnostic.
        code_without_policies = re.sub(
            r"\b(?:MASK|WITH\s+ROW\s+FILTER)\s+ecom_lab\.ops\.[a-z0-9_]+\b",
            "",
            code,
            flags=re.IGNORECASE,
        )
        assert "ecom_lab." not in code_without_policies, (
            f"{path.name} hardcodes ecom_lab.; use 2-part schema.table names"
        )
        assert "/Volumes/ecom_lab/" not in code, (
            f"{path.name} hardcodes /Volumes/ecom_lab/; use ${{landing_root}}"
        )


def test_every_pipeline_dataset_meets_governance_checklist():
    datasets = _all_datasets()
    assert datasets
    for _, _, name, body in datasets:
        assert re.search(r"\bCOMMENT\b", body, re.IGNORECASE), f"{name} missing COMMENT"
        assert re.search(r"\bTBLPROPERTIES\b", body, re.IGNORECASE), f"{name} missing TBLPROPERTIES"
        assert re.search(r"""['"]quality['"]\s*=""", body), f"{name} missing quality property"
        assert re.search(r"""['"]domain['"]\s*=\s*['"]ecommerce['"]""", body), f"{name} missing domain property"
        assert not re.search(r"""['"]owner['"]\s*=""", body), f"{name} must not set reserved owner property"
        # Row filter must appear before AS SELECT/WITH, never after.
        rf_match = re.search(r"\bWITH\s+ROW\s+FILTER\b", body, re.IGNORECASE)
        as_match = re.search(r"\bAS\s+(?:SELECT|WITH)\b", body, re.IGNORECASE)
        if rf_match and as_match:
            assert rf_match.start() < as_match.start(), f"{name}: WITH ROW FILTER must precede AS query"


def test_every_pipeline_dataset_has_uc_tags_in_tags_file():
    tags_sql = chr(10).join(p.read_text() for p in PIPELINES_DIR.rglob("*_tags.sql"))
    for _, kind, schema_table, _ in _all_datasets():
        if kind == "MATERIALIZED VIEW":
            pattern = rf"ALTER\s+MATERIALIZED\s+VIEW\s+(?:ecom_lab|\$\{{catalog\}})\.{re.escape(schema_table)}\s+SET\s+TAGS\b"
            assert re.search(pattern, tags_sql, re.IGNORECASE), (
                f"{schema_table} missing ALTER MATERIALIZED VIEW ... SET TAGS in *_tags.sql"
            )
            assert not re.search(
                rf"ALTER\s+TABLE\s+(?:ecom_lab|\$\{{catalog\}})\.{re.escape(schema_table)}\b",
                tags_sql,
                re.IGNORECASE,
            ), f"{schema_table} is a MATERIALIZED VIEW and must not use ALTER TABLE in *_tags.sql"
        else:
            pattern = rf"ALTER\s+(?:STREAMING\s+)?TABLE\s+(?:ecom_lab|\$\{{catalog\}})\.{re.escape(schema_table)}\s+SET\s+TAGS\b"
            assert re.search(pattern, tags_sql, re.IGNORECASE), (
                f"{schema_table} missing table-level SET TAGS in *_tags.sql"
            )


def test_silver_joins_registered_and_watermarked():
    yml = PIPELINE_YML.read_text()
    assert "../src/ecommerce/pipelines/silver/silver_joins.sql" in yml

    datasets = {name: body for _, _, name, body in _all_datasets()}
    expected_tables = {
        "silver.orders_enriched_inner",
        "silver.orders_enriched_left",
        "silver.orders_enriched_repaired",
        "ops.orphan_orders",
        "silver.click_to_order",
        "silver.click_to_order_left",
    }
    assert expected_tables.issubset(datasets)

    for stream_join in ("silver.click_to_order", "silver.click_to_order_left"):
        body = datasets[stream_join]
        watermarks = re.findall(r"WATERMARK\s+\w+\s+DELAY\s+OF\s+INTERVAL", body, re.IGNORECASE)
        assert len(watermarks) == 2, f"{stream_join} must declare watermarks on both streams"
        assert "INTERVAL 30 MINUTES" in body, f"{stream_join} must declare 30-minute join time bound"


def test_integration_test_job_and_it_target_configured():
    bundle_yml = (ROOT / "databricks.yml").read_text()
    assert "catalog: ecom_lab_it" in bundle_yml

    job_yml = (ROOT / "resources" / "integration_test_job.yml").read_text()
    for task_key in (
        "seed_events",
        "run_pipeline_initial",
        "assert_initial",
        "run_pipeline_rerun",
        "assert_idempotent",
    ):
        assert f"task_key: {task_key}" in job_yml
    assert "full_refresh: true" in job_yml
    assert "full_refresh: false" in job_yml
    assert (ROOT / "tests" / "integration" / "assert_integration.py").is_file()
