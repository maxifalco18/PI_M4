from datetime import date

from src.transformations.silver import (
    CUSTOMER_TRACKED_COLS,
    build_scd2_updates,
    transform_customers,
    transform_order_items,
    transform_orders,
)

CUSTOMER_SCHEMA = (
    "customer_id string, customer_unique_id string, customer_zip_code_prefix string, "
    "customer_city string, customer_state string, _airbyte_extracted_at string"
)


def customers(spark, *rows):
    return spark.createDataFrame(list(rows), CUSTOMER_SCHEMA)


def staged(spark, new_rows, current_rows):
    df_new = transform_customers(customers(spark, *new_rows))
    df_current = transform_customers(customers(spark, *current_rows))
    df = build_scd2_updates(df_new, df_current, "customer_id", CUSTOMER_TRACKED_COLS)
    return [(r.customer_id, r.merge_id, r.customer_city) for r in df.collect()]


def test_orders_get_partition_columns(spark):
    df = spark.createDataFrame([("O1", "2024-03-15 10:00:00")], "order_id string, order_purchase_timestamp string")
    row = transform_orders(df).first()
    assert (row.year, row.month) == (2024, 3)


def test_order_items_are_deduplicated_by_composite_key(spark):
    df = spark.createDataFrame([("O1", 1), ("O1", 1), ("O1", 2)], "order_id string, order_item_id int")
    assert transform_order_items(df).count() == 2


def test_customers_get_scd2_metadata(spark):
    row = transform_customers(customers(spark, ("C1", "U1", "01000", "sao paulo", "SP", "t1"))).first()
    assert row.is_current is True
    assert row.end_date == date(9999, 12, 31)
    assert row.effective_date is not None


def test_scd2_new_customer_is_inserted_once(spark):
    result = staged(spark, [("C1", "U1", "01000", "sao paulo", "SP", "t1")], [])
    assert result == [("C1", "C1", "sao paulo")]


def test_scd2_changed_customer_expires_and_inserts(spark):
    result = staged(
        spark,
        [("C1", "U1", "13000", "campinas", "SP", "t2")],
        [("C1", "U1", "01000", "sao paulo", "SP", "t1")],
    )
    assert sorted(result, key=str) == sorted([("C1", "C1", "campinas"), ("C1", None, "campinas")], key=str)


def test_scd2_unchanged_customer_creates_no_version(spark):
    """Re-running the same load is a no-op, even if ingestion metadata changed."""
    result = staged(
        spark,
        [("C1", "U1", "01000", "sao paulo", None, "t2")],
        [("C1", "U1", "01000", "sao paulo", None, "t1")],
    )
    assert result == []
