"""
Azure Retail Lakehouse - local PySpark + Delta implementation.
Portfolio project only; local execution does not provision Azure services.
"""
import argparse
import json
import os
from datetime import datetime, timezone

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import IntegerType, DoubleType, TimestampType
from delta import configure_spark_with_delta_pip

FILES = {
    "orders": "olist_orders_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "payments": "olist_order_payments_dataset.csv",
    "reviews": "olist_order_reviews_dataset.csv",
    "products": "olist_products_dataset.csv",
    "sellers": "olist_sellers_dataset.csv",
}

def make_spark():
    builder = (
        SparkSession.builder
        .appName("AzureRetailLakehousePortfolio")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()

def read_source(spark, path):
    if not os.path.isfile(path):
        raise FileNotFoundError(
            f"Missing required dataset file: {path}. "
            "Download the Olist CSV files and place them in the input directory."
        )
    return (spark.read.option("header", True)
            .option("inferSchema", False)
            .option("mode", "PERMISSIVE")
            .csv(path))

def write_delta(df, path):
    (df.write.format("delta").mode("overwrite")
       .option("overwriteSchema", "true").save(path))

def read_delta(spark, path):
    return spark.read.format("delta").load(path)

def count_rows(df):
    return df.count()

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input-dir", default="data/sample")
    parser.add_argument("--output-dir", default="output")
    args = parser.parse_args()

    spark = make_spark()
    spark.sparkContext.setLogLevel("WARN")
    os.makedirs(args.output_dir, exist_ok=True)

    bronze = {}
    source_counts = {}
    for name, filename in FILES.items():
        source = read_source(spark, os.path.join(args.input_dir, filename))
        source_counts[name] = source.count()
        target = os.path.join(args.output_dir, "bronze", name)
        write_delta(source, target)
        bronze[name] = read_delta(spark, target)
        print(f"BRONZE {name}: {source_counts[name]} rows")

    # SILVER: normalize names and types. Invalid timestamp strings become null.
    orders = (
        bronze["orders"]
        .select(
            F.col("order_id").cast("string"),
            F.col("customer_id").cast("string"),
            F.col("order_status").cast("string"),
            F.to_timestamp("order_purchase_timestamp").alias("order_purchase_ts"),
            F.to_timestamp("order_approved_at").alias("order_approved_ts"),
            F.to_timestamp("order_delivered_carrier_date").alias("order_carrier_ts"),
            F.to_timestamp("order_delivered_customer_date").alias("order_delivered_ts"),
            F.to_timestamp("order_estimated_delivery_date").alias("order_estimated_delivery_ts"),
        )
    )
    customers = bronze["customers"].select(
        "customer_id", "customer_unique_id", "customer_city", "customer_state"
    )
    products = bronze["products"].select(
        "product_id", "product_category_name",
        F.col("product_weight_g").cast(DoubleType()).alias("product_weight_g")
    )
    sellers = bronze["sellers"].select(
        "seller_id", "seller_city", "seller_state"
    )
    items = bronze["order_items"].select(
        "order_id", "order_item_id",
        "product_id", "seller_id",
        F.col("price").cast(DoubleType()).alias("price"),
        F.col("freight_value").cast(DoubleType()).alias("freight_value")
    )
    payments = bronze["payments"].select(
        "order_id", "payment_sequential", "payment_type",
        F.col("payment_installments").cast(IntegerType()).alias("payment_installments"),
        F.col("payment_value").cast(DoubleType()).alias("payment_value")
    )
    reviews = bronze["reviews"].select(
        "review_id", "order_id",
        F.col("review_score").cast(IntegerType()).alias("review_score")
    )

    silver_frames = {
        "orders": orders, "customers": customers, "products": products,
        "sellers": sellers, "order_items": items, "payments": payments,
        "reviews": reviews
    }
    silver = {}
    for name, df in silver_frames.items():
        path = os.path.join(args.output_dir, "silver", name)
        write_delta(df, path)
        silver[name] = read_delta(spark, path)
        print(f"SILVER {name}: {silver[name].count()} rows")

    # Aggregate one-to-many tables before joining to avoid multiplying order rows.
    item_agg = silver["order_items"].groupBy("order_id").agg(
        F.count("*").alias("item_count"),
        F.sum("price").alias("item_gross_value"),
        F.sum("freight_value").alias("freight_value"),
        F.countDistinct("product_id").alias("distinct_product_count"),
        F.countDistinct("seller_id").alias("distinct_seller_count")
    )
    payment_agg = silver["payments"].groupBy("order_id").agg(
        F.sum("payment_value").alias("payment_total_value"),
        F.count("*").alias("payment_record_count"),
        F.max("payment_installments").alias("max_payment_installments")
    )
    review_agg = silver["reviews"].groupBy("order_id").agg(
        F.avg("review_score").alias("average_review_score"),
        F.count("*").alias("review_record_count")
    )

    fact_order = (
        silver["orders"]
        .join(silver["customers"], "customer_id", "left")
        .join(item_agg, "order_id", "left")
        .join(payment_agg, "order_id", "left")
        .join(review_agg, "order_id", "left")
        .withColumn("order_purchase_date", F.to_date("order_purchase_ts"))
        .withColumn("is_delivered", (F.col("order_status") == F.lit("delivered")))
        .withColumn("pipeline_loaded_at_utc", F.current_timestamp())
    )

    daily_sales = (
        fact_order.groupBy("order_purchase_date", "customer_state")
        .agg(
            F.countDistinct("order_id").alias("order_count"),
            F.sum(F.coalesce("item_gross_value", F.lit(0.0))).alias("item_gross_value"),
            F.sum(F.coalesce("freight_value", F.lit(0.0))).alias("freight_value"),
            F.sum(F.coalesce("payment_total_value", F.lit(0.0))).alias("payment_total_value"),
            F.avg("average_review_score").alias("average_review_score")
        )
    )

    gold_fact_path = os.path.join(args.output_dir, "gold", "fact_order")
    gold_daily_path = os.path.join(args.output_dir, "gold", "daily_sales")
    write_delta(fact_order, gold_fact_path)
    write_delta(daily_sales, gold_daily_path)

    # DATA QUALITY: collect compact metrics, not entire datasets.
    order_count = orders.count()
    null_order_ids = orders.filter(F.col("order_id").isNull()).count()
    duplicate_order_ids = (
        orders.groupBy("order_id").count().filter(F.col("count") > 1).count()
    )
    negative_item_prices = items.filter(F.col("price") < 0).count()
    negative_payments = payments.filter(F.col("payment_value") < 0).count()
    orphan_items = (
        items.select("order_id").distinct()
        .join(orders.select("order_id").distinct(), "order_id", "left_anti").count()
    )
    orphan_payments = (
        payments.select("order_id").distinct()
        .join(orders.select("order_id").distinct(), "order_id", "left_anti").count()
    )
    fact_count = fact_order.count()
    fact_duplicate_orders = (
        fact_order.groupBy("order_id").count().filter(F.col("count") > 1).count()
    )

    checks = [
        {"check": "orders_order_id_not_null", "observed": null_order_ids, "expected": 0, "status": "PASS" if null_order_ids == 0 else "FAIL"},
        {"check": "orders_order_id_unique", "observed": duplicate_order_ids, "expected": 0, "status": "PASS" if duplicate_order_ids == 0 else "FAIL"},
        {"check": "item_price_non_negative", "observed": negative_item_prices, "expected": 0, "status": "PASS" if negative_item_prices == 0 else "FAIL"},
        {"check": "payment_value_non_negative", "observed": negative_payments, "expected": 0, "status": "PASS" if negative_payments == 0 else "FAIL"},
        {"check": "order_items_reference_known_orders", "observed": orphan_items, "expected": 0, "status": "PASS" if orphan_items == 0 else "FAIL"},
        {"check": "payments_reference_known_orders", "observed": orphan_payments, "expected": 0, "status": "PASS" if orphan_payments == 0 else "FAIL"},
        {"check": "gold_fact_one_row_per_order", "observed": fact_duplicate_orders, "expected": 0, "status": "PASS" if fact_duplicate_orders == 0 else "FAIL"},
    ]
    report_dir = os.path.join(args.output_dir, "reports")
    os.makedirs(report_dir, exist_ok=True)
    report = {
        "project": "Azure Retail Data Lakehouse Portfolio",
        "run_timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "input_directory": args.input_dir,
        "source_row_counts": source_counts,
        "silver_row_counts": {name: df.count() for name, df in silver.items()},
        "gold_fact_order_rows": fact_count,
        "gold_daily_sales_rows": daily_sales.count(),
        "checks": checks,
        "overall_status": "PASS" if all(c["status"] == "PASS" for c in checks) else "REVIEW"
    }
    with open(os.path.join(report_dir, "quality_report.json"), "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    with open(os.path.join(report_dir, "run_summary.json"), "w", encoding="utf-8") as f:
        json.dump({
            "run_timestamp_utc": report["run_timestamp_utc"],
            "source_row_counts": source_counts,
            "gold_fact_order_rows": fact_count,
            "gold_daily_sales_rows": report["gold_daily_sales_rows"],
            "overall_status": report["overall_status"]
        }, f, indent=2)

    print("\nQUALITY CHECKS")
    for check in checks:
        print(f'{check["status"]}: {check["check"]} | observed={check["observed"]}')
    print(f'\nPipeline complete. Overall status: {report["overall_status"]}')
    print(f"Gold fact: {gold_fact_path}")
    print(f"Gold daily sales: {gold_daily_path}")
    spark.stop()

if __name__ == "__main__":
    main()
