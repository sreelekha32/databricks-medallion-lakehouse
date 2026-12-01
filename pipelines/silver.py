# Databricks notebook source
# Silver layer: typed, deduplicated, validated data.
# Data quality rules use DLT expectations:
#   expect            -> record violations, keep rows
#   expect_or_drop    -> drop violating rows
#   expect_or_fail    -> stop the pipeline
import dlt
from pyspark.sql import functions as F


@dlt.table(name="silver_orders", table_properties={"quality": "silver"})
@dlt.expect_or_drop("order_id_not_null", "order_id IS NOT NULL")
@dlt.expect_or_drop("customer_id_not_null", "customer_id IS NOT NULL")
@dlt.expect("valid_purchase_ts", "order_purchase_ts IS NOT NULL")
@dlt.expect("delivered_after_purchase",
            "order_delivered_customer_ts IS NULL OR order_delivered_customer_ts >= order_purchase_ts")
def silver_orders():
    return (
        dlt.read_stream("bronze_orders")
        .select(
            "order_id",
            "customer_id",
            F.lower("order_status").alias("order_status"),
            F.to_timestamp("order_purchase_timestamp").alias("order_purchase_ts"),
            F.to_timestamp("order_approved_at").alias("order_approved_ts"),
            F.to_timestamp("order_delivered_customer_date").alias("order_delivered_customer_ts"),
            F.to_timestamp("order_estimated_delivery_date").alias("order_estimated_delivery_ts"),
        )
        .dropDuplicates(["order_id"])
    )


@dlt.table(name="silver_order_items", table_properties={"quality": "silver"})
@dlt.expect_or_drop("keys_not_null", "order_id IS NOT NULL AND product_id IS NOT NULL AND seller_id IS NOT NULL")
@dlt.expect_or_drop("price_non_negative", "price >= 0")
@dlt.expect("freight_non_negative", "freight_value >= 0")
def silver_order_items():
    return (
        dlt.read_stream("bronze_order_items")
        .select(
            "order_id",
            F.col("order_item_id").cast("int").alias("order_item_id"),
            "product_id",
            "seller_id",
            F.col("price").cast("decimal(12,2)").alias("price"),
            F.col("freight_value").cast("decimal(12,2)").alias("freight_value"),
        )
        .dropDuplicates(["order_id", "order_item_id"])
    )


@dlt.table(name="silver_order_payments", table_properties={"quality": "silver"})
@dlt.expect_or_drop("order_id_not_null", "order_id IS NOT NULL")
@dlt.expect_or_drop("payment_value_non_negative", "payment_value >= 0")
def silver_order_payments():
    return (
        dlt.read_stream("bronze_order_payments")
        .select(
            "order_id",
            F.col("payment_sequential").cast("int").alias("payment_sequential"),
            "payment_type",
            F.col("payment_installments").cast("int").alias("payment_installments"),
            F.col("payment_value").cast("decimal(12,2)").alias("payment_value"),
        )
        .dropDuplicates(["order_id", "payment_sequential"])
    )


@dlt.table(name="silver_customers", table_properties={"quality": "silver"})
@dlt.expect_or_drop("customer_id_not_null", "customer_id IS NOT NULL")
def silver_customers():
    return (
        dlt.read_stream("bronze_customers")
        .select(
            "customer_id",
            "customer_unique_id",
            F.initcap("customer_city").alias("customer_city"),
            F.upper("customer_state").alias("customer_state"),
        )
        .dropDuplicates(["customer_id"])
    )


@dlt.table(name="silver_sellers", table_properties={"quality": "silver"})
@dlt.expect_or_drop("seller_id_not_null", "seller_id IS NOT NULL")
def silver_sellers():
    return (
        dlt.read_stream("bronze_sellers")
        .select(
            "seller_id",
            F.initcap("seller_city").alias("seller_city"),
            F.upper("seller_state").alias("seller_state"),
        )
        .dropDuplicates(["seller_id"])
    )


@dlt.table(name="silver_products", table_properties={"quality": "silver"})
@dlt.expect_or_drop("product_id_not_null", "product_id IS NOT NULL")
def silver_products():
    return (
        dlt.read_stream("bronze_products")
        .select(
            "product_id",
            F.coalesce("product_category_name", F.lit("unknown")).alias("product_category"),
            F.col("product_weight_g").cast("int").alias("product_weight_g"),
        )
        .dropDuplicates(["product_id"])
    )
