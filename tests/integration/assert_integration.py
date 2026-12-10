# Databricks notebook source
# MAGIC %md
# MAGIC # E-commerce Pipeline Integration Assertions (IT-01, IT-04, IT-07)
# MAGIC
# MAGIC Runs in two phases inside `integration_test_job`:
# MAGIC - `phase=initial`: verifies Bronze counts, Silver key integrity, quarantine cleanliness,
# MAGIC   join invariants, and UC row-filter/mask attachment, then snapshots all table counts.
# MAGIC - `phase=idempotent`: re-counts every table after a second pipeline run with zero new files
# MAGIC   and asserts zero row changes (`IT-04`).

# COMMAND ----------

import json

dbutils.widgets.text("catalog", "ecom_lab_it", "Catalog")
dbutils.widgets.dropdown("phase", "initial", ["initial", "idempotent"], "Verification phase")

CATALOG = dbutils.widgets.get("catalog")
PHASE = dbutils.widgets.get("phase")

BRONZE_FEEDS = ["customers", "products", "inventory", "orders", "clicks"]
TRACKED_TABLES = [
    "bronze.customers",
    "bronze.products",
    "bronze.inventory",
    "bronze.orders",
    "bronze.clicks",
    "silver.customers_scd2",
    "silver.products_scd1",
    "silver.inventory_scd1",
    "silver.orders",
    "silver.clicks",
    "silver.orders_enriched_inner",
    "silver.orders_enriched_left",
    "silver.orders_enriched_repaired",
    "silver.click_to_order",
    "silver.click_to_order_left",
    "ops.cdc_quarantine",
    "ops.orphan_orders",
]


def table_count(rel_name: str) -> int:
    return spark.table(f"`{CATALOG}`.{rel_name}").count()


def snapshot_counts() -> dict[str, int]:
    return {tbl: table_count(tbl) for tbl in TRACKED_TABLES}


def assert_initial():
    counts = snapshot_counts()
    print("Initial table counts:", json.dumps(counts, indent=2))

    # 1. IT-01: Bronze counts match exact lines written by seed_events.
    totals_raw = dbutils.jobs.taskValues.get(
        taskKey="seed_events",
        key="totals",
        default=None,
        debugValue=None,
    )
    if totals_raw:
        expected = json.loads(totals_raw)
        for feed in BRONZE_FEEDS:
            actual = counts[f"bronze.{feed}"]
            assert actual == expected[feed], (
                f"IT-01 bronze.{feed}: expected {expected[feed]} rows, got {actual}"
            )
    else:
        for feed in BRONZE_FEEDS:
            assert counts[f"bronze.{feed}"] > 0, f"IT-01 bronze.{feed} is empty"

    # 2. Silver key integrity: zero NULL keys and zero duplicate active keys.
    key_checks = [
        ("silver.customers_scd2", "customer_id", "__END_AT IS NULL"),
        ("silver.products_scd1", "product_id", "1 = 1"),
        ("silver.inventory_scd1", "product_id, warehouse_id", "1 = 1"),
        ("silver.orders", "order_id", "1 = 1"),
        ("silver.clicks", "event_id", "1 = 1"),
    ]
    for tbl, key_cols, active_filter in key_checks:
        assert counts[tbl] > 0, f"{tbl} is empty"
        key_list = [k.strip() for k in key_cols.split(",")]
        null_pred = " OR ".join(f"{k} IS NULL" for k in key_list)
        nulls = spark.sql(
            f"SELECT COUNT(*) FROM `{CATALOG}`.{tbl} WHERE {null_pred}"
        ).collect()[0][0]
        assert nulls == 0, f"{tbl} has {nulls} rows with NULL key ({key_cols})"

        dups = spark.sql(
            f"SELECT COUNT(*) FROM ("
            f"  SELECT {key_cols}, COUNT(*) AS c FROM `{CATALOG}`.{tbl} "
            f"  WHERE {active_filter} GROUP BY {key_cols} HAVING COUNT(*) > 1"
            f")"
        ).collect()[0][0]
        assert dups == 0, f"{tbl} has {dups} duplicate active keys ({key_cols})"

    # 3. Happy path produces zero quarantined rows.
    assert counts["ops.cdc_quarantine"] == 0, (
        f"Expected 0 quarantined rows on happy path, got {counts['ops.cdc_quarantine']}"
    )

    # 4. Join invariants (orders_enriched_repaired + click_to_order).
    assert counts["silver.orders_enriched_repaired"] == counts["silver.orders"], (
        f"orders_enriched_repaired ({counts['silver.orders_enriched_repaired']}) "
        f"!= silver.orders ({counts['silver.orders']})"
    )
    bad_status = spark.sql(
        f"SELECT COUNT(*) FROM `{CATALOG}`.silver.orders_enriched_repaired "
        f"WHERE join_status NOT IN ('POINT_IN_TIME', 'EARLY_FACT_REPAIRED', 'ORPHAN')"
    ).collect()[0][0]
    assert bad_status == 0, f"Found {bad_status} invalid join_status rows"

    out_of_bound = spark.sql(
        f"SELECT COUNT(*) FROM `{CATALOG}`.silver.click_to_order "
        f"WHERE seconds_to_order < 0 OR seconds_to_order > 1800"
    ).collect()[0][0]
    assert out_of_bound == 0, f"Found {out_of_bound} click_to_order rows outside 30m bound"

    # 5. IT-07 / GV-03: UC row filter and column masks survived full refresh.
    for tbl in ("silver.customers_scd2", "silver.orders", "silver.orders_enriched_repaired"):
        desc_text = " ".join(
            str(r) for r in spark.sql(f"DESCRIBE TABLE EXTENDED `{CATALOG}`.{tbl}").collect()
        )
        assert "province_filter" in desc_text, f"{tbl} missing province_filter row filter"

    cust_desc = " ".join(
        str(r)
        for r in spark.sql(f"DESCRIBE TABLE EXTENDED `{CATALOG}`.silver.customers_scd2").collect()
    )
    for mask_fn in ("mask_email", "mask_phone", "mask_address"):
        assert mask_fn in cust_desc, f"silver.customers_scd2 missing {mask_fn} column mask"

    # Persist initial counts for Task 5 (IT-04 idempotent rerun verification).
    dbutils.jobs.taskValues.set(key="initial_counts", value=json.dumps(counts))
    print("Phase 'initial' PASSED.")


def assert_idempotent():
    before_raw = dbutils.jobs.taskValues.get(
        taskKey="assert_initial",
        key="initial_counts",
    )
    before = json.loads(before_raw)
    after = snapshot_counts()
    print("Post-rerun table counts:", json.dumps(after, indent=2))

    diffs = {
        tbl: {"before": before[tbl], "after": after[tbl]}
        for tbl in TRACKED_TABLES
        if before[tbl] != after[tbl]
    }
    assert not diffs, f"IT-04 idempotency failed; counts changed on rerun: {diffs}"
    print("Phase 'idempotent' PASSED (zero row changes across all 17 tables).")


if PHASE == "initial":
    assert_initial()
elif PHASE == "idempotent":
    assert_idempotent()
else:
    raise ValueError(f"Unknown phase: {PHASE}")
