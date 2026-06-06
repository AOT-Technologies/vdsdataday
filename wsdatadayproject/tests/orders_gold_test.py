"""Unit tests for the gold layer pure logic (aggregates from silver-shaped data)."""

from datetime import datetime, timezone

from wsdatadayproject.gold import customer_summary, daily_category_sales

SILVER_SCHEMA = (
    "order_id string, order_ts timestamp, status string, customer_id string, customer_name string, "
    "customer_city string, item_id string, category string, quantity int, line_amount double"
)


def _line(order_id, ts, status, customer, item_id, category, quantity, line_amount):
    cust_id, cust_name, cust_city = customer
    return (order_id, ts, status, cust_id, cust_name, cust_city, item_id, category, quantity, line_amount)


ALICE = ("CUST-501", "Alice Tremblay", "Victoria")
EMMA = ("CUST-505", "Emma Wilson", "Portland")

JUNE_1 = datetime(2026, 6, 1, 8, 0, 0, tzinfo=timezone.utc)
JUNE_2 = datetime(2026, 6, 2, 9, 0, 0, tzinfo=timezone.utc)


def _sample(spark):
    return spark.createDataFrame(
        [
            _line("ORD-1001", JUNE_1, "CONFIRMED", ALICE, "ITM-1", "Electronics", 1, 129.99),
            _line("ORD-1001", JUNE_1, "CONFIRMED", ALICE, "ITM-2", "Electronics", 2, 79.00),
            _line("ORD-1005", JUNE_2, "CONFIRMED", ALICE, "ITM-1", "Accessories", 1, 24.99),
            _line("ORD-1006", JUNE_1, "CANCELLED", EMMA, "ITM-1", "Electronics", 1, 189.95),
        ],
        SILVER_SCHEMA,
    )


def test_daily_category_sales_aggregates_per_day_and_category(spark):
    rows = {(str(r.order_date), r.category): r for r in daily_category_sales(_sample(spark)).collect()}

    electronics = rows[("2026-06-01", "Electronics")]
    assert electronics.order_count == 1  # ORD-1001 only; cancelled ORD-1006 excluded
    assert electronics.total_quantity == 3
    assert electronics.gross_revenue == round(129.99 + 79.00, 2)
    assert ("2026-06-02", "Accessories") in rows


def test_gold_aggregates_exclude_cancelled_orders(spark):
    sales = {(str(r.order_date), r.category): r for r in daily_category_sales(_sample(spark)).collect()}
    summary = customer_summary(_sample(spark)).collect()

    # Emma's cancelled 189.95 order must not contribute to June 1 Electronics revenue
    assert sales[("2026-06-01", "Electronics")].gross_revenue == round(129.99 + 79.00, 2)
    assert [r.customer_id for r in summary] == ["CUST-501"]  # Emma only had a cancelled order


def test_customer_summary_lifetime_metrics(spark):
    alice = customer_summary(_sample(spark)).collect()[0]

    assert alice.total_orders == 2
    assert alice.total_items == 4
    assert alice.lifetime_spend == round(129.99 + 79.00 + 24.99, 2)
    assert alice.first_order_ts < alice.last_order_ts
