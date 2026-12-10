"""Basic Lakeflow pipeline unit test for silver/ops join logic (orphan_orders).

Run on Databricks via:
    databricks pipelines test ecom_pipeline -t dev
or from the Lakeflow Pipelines Editor (Run pipeline -> Run tests).

Note: Datasets with a UC row filter that queries a lookup table
(WITH ROW FILTER ${catalog}.ops.province_filter) cannot currently run under
TestPipeline Beta's table-redirection sandbox; test row-filtered tables via
the integration test job instead.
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


def test_orphan_orders_captures_only_unmatched_placed_orders(test_spark):
    """Placed orders with no active customer land in ops.orphan_orders; matched and update events do not."""
    catalog = (
        getattr(test_pipeline, "catalog", None)
        or getattr(test_pipeline, "default_catalog", None)
        or "ecom_lab"
    )

    # 1. Mock silver.customers_scd2: customer 1 is active (__END_AT IS NULL).
    test_spark.createDataFrame(
        [(1, None)],
        "customer_id bigint, __END_AT timestamp",
    ).write.saveAsTable(f"{catalog}.silver.customers_scd2")

    # 2. Mock bronze.orders with 3 Debezium CDC envelopes:
    #    - order 101 (op='c', customer 1): matched -> should NOT appear in orphan_orders
    #    - order 102 (op='c', customer 999): unmatched -> MUST appear in orphan_orders
    #    - order 103 (op='u', customer 998): status update (not placed) -> should NOT appear
    now = datetime(2026, 1, 5, 12, 0, 0)
    ts_ms = int(now.timestamp() * 1000)
    order_row = (
        "struct<order_id:bigint, customer_id:bigint, items:string, total:double, "
        "status:string, order_ts:string, province:string>"
    )
    schema = (
        f"op string, source struct<lsn:bigint>, ts_ms bigint, "
        f"before {order_row}, after {order_row}, _ingest_ts timestamp, _source_file string"
    )
    test_spark.createDataFrame(
        [
            ("c", (1,), ts_ms, None, (101, 1, "[]", 50.0, "paid", "2026-01-05T12:00:00Z", "ON"), now, "test.json"),
            ("c", (2,), ts_ms, None, (102, 999, "[]", 75.0, "paid", "2026-01-05T12:00:00Z", "ON"), now, "test.json"),
            ("u", (3,), ts_ms, None, (103, 998, "[]", 20.0, "shipped", "2026-01-05T12:00:00Z", "ON"), now, "test.json"),
        ],
        schema,
    ).write.saveAsTable(f"{catalog}.bronze.orders")

    # 3. Run only ops.orphan_orders from silver.sql + silver_joins.sql.
    status = test_pipeline.run(test_spark, {f"{catalog}.ops.orphan_orders"})

    if not status.is_success:
        details = [f"error_class={getattr(status, 'error_class', None)!r}"]
        err_msg = getattr(status, "error_message", None)
        if err_msg:
            details.append("error_message=" + err_msg[:400])
        pytest.fail("Pipeline test run failed: " + " | ".join(details))

    # 4. Assert only order 102 (unmatched placed order) landed in ops.orphan_orders.
    rows = test_spark.table(f"{catalog}.ops.orphan_orders").collect()
    assert len(rows) == 1
    assert rows[0].order_id == 102
    assert rows[0].customer_id == 999
