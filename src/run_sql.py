

from pathlib import Path
from src.pipeline import make_spark

spark = make_spark()

# Load Gold fact table
fact_order = spark.read.format("delta").load(
    "output_full/gold/fact_order"
)

# Load Silver tables for product analysis
order_items = spark.read.format("delta").load(
    "output_full/silver/order_items"
)

products = spark.read.format("delta").load(
    "output_full/silver/products"
)

# Register temporary SQL views
fact_order.createOrReplaceTempView("fact_order")
order_items.createOrReplaceTempView("order_items")
products.createOrReplaceTempView("products")

# Execute all three SQL files
sql_files = [
    "sql/01_sales_performance.sql",
    "sql/02_customer_analysis.sql",
    "sql/03_product_analysis.sql"
]

for file_name in sql_files:
    print(f"\n========== {file_name} ==========")

    sql_text = Path(file_name).read_text(encoding="utf-8")
    queries = [q.strip() for q in sql_text.split(";") if q.strip()]

    for number, query in enumerate(queries, start=1):
        print(f"\n--- Query {number} ---")
        spark.sql(query).show(20, truncate=False)

spark.stop()
