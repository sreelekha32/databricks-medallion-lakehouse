# Data

Dataset: **Olist Brazilian E-Commerce** (public, ~100k orders, 2016–2018).
Source: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce (free Kaggle account required).

Files are not committed to git. Download the CSVs and upload them to a Unity Catalog volume,
one folder per table:

```
/Volumes/<catalog>/<schema>/raw/olist/
  olist_orders_dataset/olist_orders_dataset.csv
  olist_order_items_dataset/olist_order_items_dataset.csv
  olist_order_payments_dataset/olist_order_payments_dataset.csv
  olist_customers_dataset/olist_customers_dataset.csv
  olist_products_dataset/olist_products_dataset.csv
  olist_sellers_dataset/olist_sellers_dataset.csv
```

To demonstrate incremental ingestion, upload the files in several batches (for example, split
orders by month) and re-run the pipeline: Auto Loader only picks up new files.
