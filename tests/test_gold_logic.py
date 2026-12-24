import pytest

from src.transformations.gold import (
    transform_customer_segmentation,
    transform_order_value_metrics,
    transform_sales_by_category,
    transform_sales_by_payment,
    unify_lambda_orders,
)


@pytest.fixture
def batch_orders(spark):
    return spark.createDataFrame(
        [("O1", "C1", "2024-01-01 10:00:00", 2024, 1), ("O2", "C1", "2024-01-20 10:00:00", 2024, 1)],
        "order_id string, customer_id string, order_purchase_timestamp string, year int, month int",
    )


@pytest.fixture
def streaming_orders(spark):
    return spark.createDataFrame(
        [("O3", "C2", "2024-02-05 09:00:00", 70.0)],
        "order_id string, customer_id string, event_timestamp string, order_value double",
    )


@pytest.fixture
def order_values(spark):
    """Order totals computed from payments: they only exist for batch orders."""
    return spark.createDataFrame([("O1", 100.0), ("O2", 50.0)], "order_id string, order_value double")


def test_unify_adds_streaming_orders_with_partition_columns(batch_orders, streaming_orders):
    rows = {r.order_id: r for r in unify_lambda_orders(batch_orders, streaming_orders).collect()}
    assert set(rows) == {"O1", "O2", "O3"}
    assert (rows["O3"].year, rows["O3"].month) == (2024, 2)


def test_unify_keeps_one_row_per_order(batch_orders):
    assert unify_lambda_orders(batch_orders, batch_orders).count() == 2


def test_unify_halts_on_null_order_id(spark, batch_orders):
    bad = spark.createDataFrame(
        [(None, "C9", "2024-01-01 10:00:00", 2024, 1)], batch_orders.schema
    )
    with pytest.raises(Exception, match="Critical DQ Failure"):
        unify_lambda_orders(batch_orders, bad)


def test_sales_by_category(spark, batch_orders):
    items = spark.createDataFrame(
        [("O1", 1, "P1", 60.0), ("O1", 2, "P1", 40.0), ("O2", 1, "P2", 50.0)],
        "order_id string, order_item_id int, product_id string, price double",
    )
    products = spark.createDataFrame(
        [("P1", "electronics"), ("P2", "books")], "product_id string, product_category_name string"
    )
    rows = {r.product_category_name: r for r in transform_sales_by_category(items, products, batch_orders).collect()}
    assert (rows["electronics"].total_revenue, rows["electronics"].total_items_sold) == (100.0, 2)
    assert (rows["books"].total_revenue, rows["books"].total_items_sold) == (50.0, 1)


def test_sales_by_payment(spark, batch_orders):
    payments = spark.createDataFrame(
        [("O1", "credit_card", 100.0), ("O2", "credit_card", 50.0)],
        "order_id string, payment_type string, payment_value double",
    )
    row = transform_sales_by_payment(payments, batch_orders).first()
    assert (row.payment_type, row.total_revenue, row.total_transactions) == ("credit_card", 150.0, 2)


def test_customer_segmentation_combines_batch_and_streaming(spark, batch_orders, streaming_orders, order_values):
    customers = spark.createDataFrame([("C1", "U1"), ("C2", "U2")], "customer_id string, customer_unique_id string")
    orders = unify_lambda_orders(batch_orders, streaming_orders)
    rows = {r.customer_unique_id: r for r in transform_customer_segmentation(orders, customers, order_values).collect()}
    assert (rows["U1"].frequency, rows["U1"].monetary) == (2, 150.0)
    assert (rows["U2"].frequency, rows["U2"].monetary) == (1, 70.0)


def test_order_value_metrics(batch_orders, streaming_orders, order_values):
    orders = unify_lambda_orders(batch_orders, streaming_orders)
    rows = {(r.year, r.month): r for r in transform_order_value_metrics(order_values, orders).collect()}
    jan, feb = rows[(2024, 1)], rows[(2024, 2)]
    assert (jan.average_ticket, jan.max_ticket, jan.min_ticket, jan.total_orders) == (75.0, 100.0, 50.0, 2)
    assert (feb.average_ticket, feb.total_orders) == (70.0, 1)
