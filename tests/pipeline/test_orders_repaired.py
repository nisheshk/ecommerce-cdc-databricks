"""Basic Lakeflow pipeline unit test for silver.orders_enriched_repaired.

Run on Databricks via:
    databricks pipelines test ecom_pipeline -t dev
or from the Lakeflow Pipelines Editor (Run pipeline -> Run tests).
"""

from datetime import datetime

import pytest

_pipelines_testing = pytest.importorskip(
    "pyspark.pipelines.testing",
    reason="Lakeflow pipeline unit tests run on Databricks via 'databricks pipelines test'",
)
TestPipeline = _pipelines_testing.TestPipeline
test_spark = _pipelines_testing.test_spark

test_pipeline = TestPipeline.active()


def test_orders_enriched_repaired_matches_point_in_time(test_spark):
    """Order placed while customer lived in ON matches the ON/bronze SCD2 version."""
    # Allow current_user() through ecom_lab.ops.province_filter if redirected to temp schema.
    test_spark.sql(
        "CREATE TABLE ecom_lab.ops.user_region_access AS "
        "SELECT current_user() AS user_email, 'ALL' AS province"
    )

    # 1. Mock silver.customers_scd2 (customer 1 moved ON -> BC on Jan 10).
    test_spark.createDataFrame(
        [
            (1, "ON", "bronze", "hash_1", datetime(2026, 1, 1), datetime(2026, 1, 10)),
            (1, "BC", "gold", "hash_1", datetime(2026, 1, 10), None),
        ],
        "customer_id bigint, province string, loyalty_tier string, "
        "email_hash string, __START_AT timestamp, __END_AT timestamp",
    ).write.saveAsTable("ecom_lab.silver.customers_scd2")

    # 2. Mock silver.orders (order placed Jan 5 -> should match Jan 1-10 ON/bronze version).
    test_spark.createDataFrame(
        [(101, 1, "[]", 50.0, "paid", datetime(2026, 1, 5), "ON", "CLEAN")],
        "order_id bigint, customer_id bigint, items string, total double, "
        "status string, order_ts timestamp, province string, data_quality_flag string",
    ).write.saveAsTable("ecom_lab.silver.orders")

    # 3. Run only orders_enriched_repaired from src/ecommerce/pipelines/silver/silver_joins.sql.
    status = test_pipeline.run(
        test_spark,
        {"ecom_lab.silver.orders_enriched_repaired"},
    )

    # 4. Verify the point-in-time join result.
    assert status.is_success
    rows = test_spark.table("ecom_lab.silver.orders_enriched_repaired").collect()
    assert len(rows) == 1
    assert rows[0].customer_province == "ON"
    assert rows[0].customer_loyalty_tier == "bronze"
    assert rows[0].join_status == "POINT_IN_TIME"
