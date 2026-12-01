# Databricks notebook source
# Bronze layer: ingest raw Olist CSV files incrementally with Auto Loader.
# Raw data is kept as-is (all columns as strings) plus ingestion metadata.
import dlt
from pyspark.sql import functions as F

# Set in the pipeline configuration, e.g. /Volumes/<catalog>/<schema>/raw/olist
SOURCE_PATH = spark.conf.get("source_path")

# table name -> source folder/file prefix
TABLES = {
    "orders": "olist_orders_dataset",
    "order_items": "olist_order_items_dataset",
    "order_payments": "olist_order_payments_dataset",
    "customers": "olist_customers_dataset",
    "products": "olist_products_dataset",
    "sellers": "olist_sellers_dataset",
}


def make_bronze(name: str, folder: str):
    @dlt.table(
        name=f"bronze_{name}",
        comment=f"Raw {name} ingested with Auto Loader",
        table_properties={"quality": "bronze"},
    )
    def _bronze():
        return (
            spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "csv")
            .option("header", "true")
            .option("cloudFiles.inferColumnTypes", "false")  # keep raw as strings
            .load(f"{SOURCE_PATH}/{folder}")
            .withColumn("_ingested_at", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
        )


for _name, _folder in TABLES.items():
    make_bronze(_name, _folder)
