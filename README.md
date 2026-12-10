# Azure Retail Data Lakehouse (Portfolio Project)

An intermediate-level retail data engineering portfolio project using PySpark and Delta Lake. It implements a Bronze → Silver → Gold pipeline, data-quality checks, audit output, and analytics-ready tables.

> **Portfolio / learning project only.** This repository does not represent production work performed for an employer. The pipeline runs locally with free, open-source tools. The Azure mapping in `docs/architecture.md` is a proposed cloud deployment design; Azure services are not provisioned by this repository.

## 1. What this project demonstrates

- Batch ingestion of multiple related CSV datasets.
- Bronze raw-data preservation in Delta format.
- Silver cleaning, type casting, timestamp parsing, and normalization.
- Gold order-level fact and daily sales aggregates.
- Avoidance of join fan-out by aggregating order items, payments, and reviews before joining.
- Data-quality checks and a run audit report.
- Reproducible local execution and GitHub-ready documentation.

## 2. Architecture

```text
Olist CSV files
      |
      v
Batch ingestion (PySpark)
      |
      v
BRONZE: raw source tables in Delta
      |
      v
SILVER: cleaned / typed tables
      |
      +-------------------------------+
      |               |               |
      v               v               v
  Order items      Payments        Reviews
  aggregated       aggregated      aggregated
      |               |               |
      +---------------+---------------+
                      |
                      v
GOLD: fact_order + daily_sales
                      |
                      v
       SQL analysis / Power BI (optional)
```

Cloud mapping (design only): local files → Azure Data Lake Storage Gen2; local PySpark execution → Azure Databricks; scheduled batch trigger → Azure Data Factory or Databricks Workflows; quality and run logs → Azure Monitor / Log Analytics. Do not claim these Azure services were deployed unless you actually deploy and test them.

## 3. Dataset

Use the **Olist Brazilian E-Commerce Public Dataset** from Kaggle:

https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

Download and extract the CSVs into `data/raw/`. The pipeline requires these seven files:

- `olist_orders_dataset.csv`
- `olist_customers_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_order_payments_dataset.csv`
- `olist_order_reviews_dataset.csv`
- `olist_products_dataset.csv`
- `olist_sellers_dataset.csv`

Optional file: `product_category_name_translation.csv` (not required by the starter pipeline).

The dataset is distributed under the CC BY-NC-SA 4.0 license according to the published dataset source. Review the dataset page and license terms before redistributing the data. **Do not commit the full Kaggle dataset to GitHub.** Keep raw data local; `.gitignore` excludes `data/raw/` and generated output.

For a quick first run, the repository includes a tiny synthetic sample in `data/sample/`. It is only test data and is not a substitute for the full Olist dataset.

## 4. Free environment

Recommended local setup:
- Python 3.10 or 3.11
- Java 11 or 17
- VS Code (or another editor)
- Git and GitHub account
- PySpark + Delta Lake (open source)

Create a virtual environment:

### Windows PowerShell
```powershell
py -3.11 -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### macOS / Linux
```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install --upgrade pip
pip install -r requirements.txt
```

Check Java:
```bash
java -version
```

If Java is not installed, install a supported JDK 11 or 17 distribution and set `JAVA_HOME`.

## 5. Run the sample first

From the repository root:

```bash
python src/pipeline.py --input-dir data/sample --output-dir output
```

Expected outputs:
```text
output/
  bronze/
  silver/
  gold/
    fact_order/
    daily_sales/
  reports/
    quality_report.json
    run_summary.json
```

The sample is deliberately small. It proves that the code runs; it does not produce statistically meaningful business insights.

## 6. Run with the full Olist dataset

After downloading and extracting the seven required CSVs into `data/raw/`:

```bash
python src/pipeline.py --input-dir data/raw --output-dir output
```

The pipeline writes Delta tables to the output directory. Re-running the pipeline replaces the project output for a reproducible full refresh. Incremental loading / CDC is a sensible next enhancement, but is not implemented in this starter version.

## 7. Data model

### Silver
- `orders`: one row per order, parsed purchase/approval/carrier/delivery timestamps.
- `customers`: customer identifiers and location.
- `products`: product category and dimensions/weight.
- `sellers`: seller location.
- `order_items`: line-level order items with numeric price/freight.
- `payments`: payment records with numeric amount/installments.
- `reviews`: review records with numeric score.

### Gold
- `fact_order`: one row per order. Item, payment and review metrics are aggregated to order level before joining, preventing row multiplication.
- `daily_sales`: daily order and revenue metrics, grouped by purchase date and customer state.

`item_gross_value` is the sum of item prices. `freight_value` is the sum of freight charges. `payment_total_value` is the sum of payment records. These are separate measures and should not be assumed to be equal.

## 8. Data-quality checks

The pipeline records pass/fail checks for:
- Non-null order IDs.
- Unique order IDs in the order table.
- Non-negative item prices.
- Non-negative payment values.
- Referential integrity: order items reference known orders.
- Referential integrity: payments reference known orders.

Review `output/reports/quality_report.json`. A failed check is reported; this starter project does not automatically stop the run for every failure. Explain any exceptions in your project notes.

## 9. Example SQL questions

Run these in a Spark SQL session after loading the Gold Delta tables, or use the Delta paths in a local Spark session.

```sql
-- Daily order and revenue trend
SELECT order_purchase_date,
       SUM(order_count) AS orders,
       ROUND(SUM(item_gross_value), 2) AS item_revenue
FROM gold_daily_sales
GROUP BY order_purchase_date
ORDER BY order_purchase_date;

-- State-level order performance
SELECT customer_state,
       SUM(order_count) AS orders,
       ROUND(SUM(item_gross_value), 2) AS item_revenue
FROM gold_daily_sales
GROUP BY customer_state
ORDER BY item_revenue DESC;

-- Order-level payment vs item value checks
SELECT order_id, item_gross_value, payment_total_value,
       (payment_total_value - item_gross_value) AS payment_item_difference
FROM gold_fact_order
ORDER BY ABS(payment_item_difference) DESC;
```

For local Spark SQL, load the Delta paths into temporary views. Example:
```python
spark.read.format("delta").load("output/gold/fact_order").createOrReplaceTempView("gold_fact_order")
spark.read.format("delta").load("output/gold/daily_sales").createOrReplaceTempView("gold_daily_sales")
```

## 10. Validation checklist

- [ ] Run the sample pipeline successfully.
- [ ] Confirm `fact_order` contains no duplicate `order_id`.
- [ ] Confirm `daily_sales` is grouped by date and state.
- [ ] Review every failed check in `quality_report.json`.
- [ ] Run the pipeline with the full Olist CSV files.
- [ ] Compare source row counts with Bronze counts.
- [ ] Record the final counts and observations in your GitHub README.
- [ ] Add screenshots of pipeline execution and SQL results.
- [ ] Explain the reason for aggregating items, payments, and reviews before joining.

## 11. GitHub publishing

```bash
git init
git add README.md requirements.txt .gitignore src docs notebooks data/sample
git commit -m "Build PySpark retail lakehouse pipeline"
git branch -M main
git remote add origin https://github.com/YOUR-USERNAME/azure-retail-lakehouse.git
git push -u origin main
```

Do not add `.venv/`, full raw data, generated output, credentials, access keys, or personal information.

## 12. Resume wording — only after you have run and verified it

**Azure Retail Data Lakehouse | Personal Portfolio Project**  
*PySpark, Python, Delta Lake, SQL*

- Built a batch data lakehouse pipeline to ingest related retail CSV datasets and organize data into Bronze, Silver, and Gold layers using PySpark and Delta Lake.
- Cleaned and standardized order, customer, product, payment, and review data; applied type casting, timestamp parsing, null handling, and referential-integrity checks.
- Created an order-level fact table and daily sales aggregates, pre-aggregating one-to-many datasets to prevent join fan-out.
- Generated data-quality and run-audit reports to track validation results and processing counts.

Only include technologies and bullets that you personally implemented and can explain in an interview. If you run this locally, say **PySpark and Delta Lake local implementation**. Do not say Azure Data Factory / ADLS Gen2 / Azure Databricks were deployed unless you actually deploy and test those services.

## 13. Limitations and next improvements

This is a batch full-refresh starter pipeline. It does not yet implement:
- ADF orchestration or a deployed Azure storage account.
- Incremental watermark loading or CDC.
- Automated unit tests / CI pipeline.
- Production alerting, secrets management, or access control.

Good next steps: add incremental processing, unit tests, a Power BI dashboard, and (if you have a safe free environment) deploy a small cloud proof of concept with strict cost controls.
