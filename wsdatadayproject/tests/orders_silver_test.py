"""Unit tests for the silver layer pure logic (flatten / quarantine / dedupe)."""

from datetime import datetime, timezone

from wsdatadayproject.silver import dedupe_latest, flatten_orders, split_quarantine

BRONZE_SCHEMA = (
    "order_id string, order_ts string, status string, payment_method string, currency string, "
    "customer struct<customer_id:string, name:string, email:string, city:string>, "
    "items array<struct<item_id:string, sku:string, product_name:string, category:string, "
    "quantity:bigint, unit_price:double>>, "
    "_ingested_at timestamp, _source_file string, _rescued_data string"
)

T1 = datetime(2026, 6, 1, 20, 0, 0, tzinfo=timezone.utc)
T2 = datetime(2026, 6, 2, 20, 0, 0, tzinfo=timezone.utc)


def _order(
    order_id="ORD-1001",
    status="CONFIRMED",
    items=None,
    ingested_at=T1,
    source_file="orders_2026-06-01.json",
    rescued=None,
):
    if items is None:
        items = [("ITM-1", "SKU-KB-201", "Mechanical Keyboard", "Electronics", 1, 129.99)]
    customer = ("CUST-501", "Alice Tremblay", "alice.tremblay@example.com", "Victoria")
    return (order_id, "2026-06-01T08:15:22Z", status, "CREDIT_CARD", "CAD", customer, items, ingested_at,
            source_file, rescued)


def test_flatten_orders_explodes_items_to_line_item_grain(spark):
    items = [
        ("ITM-1", "SKU-KB-201", "Mechanical Keyboard", "Electronics", 1, 129.99),
        ("ITM-2", "SKU-MS-105", "Wireless Mouse", "Electronics", 2, 39.50),
    ]
    df = spark.createDataFrame([_order(items=items)], BRONZE_SCHEMA)

    rows = {r.item_id: r for r in flatten_orders(df).collect()}

    assert set(rows) == {"ITM-1", "ITM-2"}
    line = rows["ITM-2"]
    assert line.order_id == "ORD-1001"
    assert line.customer_name == "Alice Tremblay"  # customer.* hoisted
    assert line.customer_city == "Victoria"
    assert line.quantity == 2
    assert line.line_amount == 2 * 39.50
    assert line.order_ts is not None  # string timestamp was cast
    assert line.channel is None  # not in source yet -> null column


def test_flatten_orders_carries_channel_when_bronze_has_evolved(spark):
    schema = BRONZE_SCHEMA + ", channel string"
    row = _order() + ("MOBILE_APP",)
    df = spark.createDataFrame([row], schema)

    assert flatten_orders(df).collect()[0].channel == "MOBILE_APP"


def test_split_quarantine_flags_null_keys_and_rescued_data(spark):
    df = spark.createDataFrame(
        [
            _order(order_id="ORD-2001"),
            _order(order_id=None),  # null business key
            _order(order_id="ORD-2002", rescued='{"quantity":"two"}'),  # rescued data
        ],
        BRONZE_SCHEMA,
    )

    clean, quarantined = split_quarantine(flatten_orders(df))

    assert [r.order_id for r in clean.collect()] == ["ORD-2001"]
    assert "_rescued_data" not in clean.columns
    bad = {r.order_id: r.quarantine_reason for r in quarantined.collect()}
    assert bad[None] == "null order_id"
    assert bad["ORD-2002"] == "rescued data present"


def test_dedupe_latest_keeps_newest_version_of_resent_order(spark):
    df = spark.createDataFrame(
        [
            _order(status="PENDING", ingested_at=T1, source_file="orders_2026-06-01.json"),
            _order(status="CONFIRMED", ingested_at=T2, source_file="orders_2026-06-02.json"),  # re-send
        ],
        BRONZE_SCHEMA,
    )
    clean, _ = split_quarantine(flatten_orders(df))

    result = dedupe_latest(clean).collect()

    assert len(result) == 1
    assert result[0].status == "CONFIRMED"
    assert result[0]._source_file == "orders_2026-06-02.json"
