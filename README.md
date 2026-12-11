# Azure Retail Data Lakehouse

A hands-on Data Engineering portfolio project built using **Python, PySpark, Delta Lake and SQL concepts**, demonstrating a Bronze–Silver–Gold Lakehouse architecture.

## Project Overview

This project demonstrates how retail e-commerce data can be ingested, transformed, cleaned, validated and prepared for analytical reporting using a Lakehouse architecture.

The pipeline currently runs locally using PySpark and Delta Lake. Azure services are included in the proposed architecture for future cloud implementation.

## Architecture

```text
CSV Source Data
      |
      v
+----------------------+
|   BRONZE LAYER       |
|   Raw Delta Data     |
+----------------------+
      |
      v
+----------------------+
|   SILVER LAYER       |
| Clean & Transform    |
+----------------------+
      |
      v
+----------------------+
|    GOLD LAYER        |
|   Fact Order         |
|   Daily Sales        |
+----------------------+
      |
      v
+----------------------+
|   QUALITY REPORTS    |
|   JSON Reports       |
+----------------------+
```

## Technology Stack

- Python
- PySpark
- Delta Lake
- SQL concepts
- JSON
- Git and GitHub
- Azure Data Lake Storage Gen2 — proposed cloud architecture
- Azure Databricks — proposed cloud architecture
- Azure Data Factory — planned orchestration option

## Dataset

The project uses the **Brazilian E-Commerce Public Dataset by Olist**.

The dataset represents e-commerce activities, including:

- Customers
- Orders
- Order Items
- Payments
- Reviews
- Products
- Sellers
- Geolocation
- Product Category Translation

Small sample CSV files are used for testing. The full source dataset is not included in the repository.

## SQL Analytics

The project includes three Spark SQL analysis modules executed against the Gold and Silver Delta tables:

- `01_sales_performance.sql`: Overall sales KPIs, monthly sales trends, state-level sales, and top states.
- `02_customer_analysis.sql`: Customer spending, top customers, repeat-customer analysis, and customer segmentation.
- `03_product_analysis.sql`: Product-category revenue and quantity, top products, and freight-cost analysis.

A total of 12 SQL queries are executed through `src/run_sql.py`.

## Key Features

- Ingests multiple CSV datasets into the Bronze layer.
- Transforms and standardizes data in the Silver layer.
- Stores processed data using Delta Lake.
- Creates Gold analytical tables:
  - Fact Order
  - Daily Sales
- Performs data-quality checks.
- Validates null values and duplicate IDs.
- Checks for non-negative item prices and payment values.
- Validates order references in related datasets.
- Generates JSON quality and pipeline execution reports.

## Project Structure

```text
azure-retail-data-lakehouse/
│
├── data/
│   └── sample/
│
├── docs/
│   └── architecture.md
│
├── notebooks/
│   └── DATABRICKS_FREE_EDITION.md
│
├── src/
│   └── pipeline.py
│
├── requirements.txt
├── README.md
└── .gitignore
```

## How to Run

### 1. Clone the repository

```bash
git clone https://github.com/nagapraveena26/azure-retail-data-lakehouse.git
```

### 2. Navigate to the project

```bash
cd azure-retail-data-lakehouse
```

### 3. Create and activate a virtual environment (optional)

```bash
python -m venv .venv
```

Windows PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

### 4. Install dependencies

```bash
pip install -r requirements.txt
```

### 5. Execute the sample pipeline

```bash
python -m src.pipeline --input-dir data/sample --output-dir output
```

### 6. Review the output

The pipeline generates:

- Bronze Delta tables
- Silver Delta tables
- Gold Fact Order table
- Gold Daily Sales table
- Data-quality report
- Pipeline execution summary

## Validation Results

The pipeline was successfully executed against both sample data and the full Olist dataset.

### Sample Dataset Test

- Pipeline execution status: PASS
- Gold Fact Order records: 4
- Gold Daily Sales records: 4
- Data-quality checks: 7 passed

### Full Olist Dataset Test

| Dataset / Output | Records |
|---|---:|
| Orders | 99,441 |
| Customers | 99,441 |
| Order Items | 112,650 |
| Payments | 103,886 |
| Reviews | 104,162 |
| Products | 32,951 |
| Sellers | 3,095 |
| Gold Fact Order | 99,441 |
| Gold Daily Sales | 10,742 |

**Data Quality Results**

- Total checks: 7
- Passed: 7
- Failed: 0
- Overall pipeline status: PASS

The checks covered null and duplicate order IDs, non-negative prices and payment values, valid order references, and one-row-per-order validation in the Gold fact table.

These results represent a successful local execution using the full dataset. They do not represent an Azure cloud deployment.

## Project Execution Screenshots

![Pipeline Summary](docs/Images/pipeline-summary.png.jpeg)

![Quality Report - Part 1](docs/Images/Quality_Report-1.jpeg)

![Quality Report - Part 2](docs/Images/Quality_Report-2.png)

![Quality Report - Part 3](docs/Images/Quality_Report-3.png)

![Quality Report - Part 4](docs/Images/Quality_Report-4.jpeg)
## Future Enhancements

- Integrate Azure Data Lake Storage Gen2.
- Implement cloud processing using Azure Databricks.
- Add orchestration using Azure Data Factory.
- Integrate Azure Monitor and Log Analytics.
- Develop Power BI dashboards for sales analytics.

## Author

**Naga Praveena**

Data Engineering | Python | SQL | PySpark | Delta Lake | Azure

GitHub: https://github.com/nagapraveena26

---

