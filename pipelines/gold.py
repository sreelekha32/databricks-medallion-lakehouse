# Databricks notebook source
# Gold layer: star schema + business metrics, built from Silver.
import dlt
from pyspark.sql import functions as F


@dlt.table(name="dim_customer", table_properties={"quality": "gold"})
def dim_customer():
    return dlt.read("silver_customers")


@dlt.table(name="dim_seller", table_properties={"quality": "gold"})
def dim_seller():
    return dlt.read("silver_sellers")


@dlt.table(name="dim_product", table_properties={"quality": "gold"})
def dim_product():
    return dlt.read("silver_products")


@dlt.table(name="dim_date", table_properties={"quality": "gold"})
def dim_date():
    dates = (
        dlt.read("silver_orders")
        .select(F.to_date("order_purchase_ts").alias("date_key"))
        .distinct()
    )
    return dates.select(
        "date_key",
        F.year("date_key").alias("year"),
        F.month("date_key").alias("month"),
        F.dayofmonth("date_key").alias("day"),
        F.date_format("date_key", "EEEE").alias("weekday"),
    )


@dlt.table(
    name="fact_order_items",
    comment="One row per order item with delivery and payment context",
    table_properties={"quality": "gold"},
)
@dlt.expect_or_fail("fact_has_valid_customer", "customer_id IS NOT NULL")
def fact_order_items():
    orders = dlt.read("silver_orders")
    items = dlt.read("silver_order_items")
    return (
        items.join(orders, "order_id", "inner")
        .select(
            "order_id",
            "order_item_id",
            "customer_id",
            "product_id",
            "seller_id",
            F.to_date("order_purchase_ts").alias("date_key"),
            "order_status",
            "price",
            "freight_value",
            (F.col("price") + F.col("freight_value")).alias("item_total"),
            F.datediff("order_delivered_customer_ts", "order_purchase_ts").alias("days_to_deliver"),
            (F.col("order_delivered_customer_ts") > F.col("order_estimated_delivery_ts")).alias("is_late"),
        )
    )


@dlt.table(name="kpi_monthly_revenue", table_properties={"quality": "gold"})
def kpi_monthly_revenue():
    return (
        dlt.read("fact_order_items")
        .filter(F.col("order_status") == "delivered")
        .groupBy(F.date_trunc("month", "date_key").alias("month"))
        .agg(
            F.sum("item_total").alias("revenue"),
            F.countDistinct("order_id").alias("orders"),
        )
    )


@dlt.table(name="kpi_delivery_performance_by_state", table_properties={"quality": "gold"})
def kpi_delivery_performance_by_state():
    return (
        dlt.read("fact_order_items")
        .join(dlt.read("dim_customer"), "customer_id")
        .filter(F.col("days_to_deliver").isNotNull())
        .groupBy("customer_state")
        .agg(
            F.avg("days_to_deliver").alias("avg_days_to_deliver"),
            F.avg(F.col("is_late").cast("int")).alias("late_rate"),
            F.countDistinct("order_id").alias("orders"),
        )
    )
