# Azure Retail Data Lakehouse

A hands-on Data Engineering portfolio project built using **Python, PySpark, Delta Lake and SQL concepts**, demonstrating a Bronze–Silver–Gold data architecture.

## Project Overview

This project demonstrates how retail e-commerce data can be ingested, transformed, cleaned, validated and prepared for analytical reporting using a Lakehouse architecture.

The implementation currently runs locally using PySpark and Delta Lake. Azure services are included in the proposed architecture for future cloud implementation.

## Architecture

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
| Clean & Transform   |
+----------------------+
      |
      v
+----------------------+
|    GOLD LAYER        |
|  Fact Order          |
|  Daily Sales         |
+----------------------+
      |
      v
+----------------------+
|  QUALITY REPORTS     |
|  JSON Reports        |
+----------------------+
```

## Technology Stack

- Python
- PySpark
- Delta Lake
- SQL concepts
- JSON
- Git and GitHub
- Azure Data Lake Storage Gen2 (proposed cloud architecture)
- Azure Databricks (proposed cloud architecture)
- Azure Data Factory (planned orchestration option)

## Dataset

The project uses the Brazilian E-Commerce Public Dataset by Olist.

The data represents e-commerce activities, including:

- Customers
- Orders
- Order Items
- Payments
- Reviews
- Products
- Sellers

The repository currently includes small synthetic sample CSV files for testing.

## Key Features

- Ingests multiple CSV datasets into the Bronze layer.
- Transforms and standardizes data in the Silver layer.
- Uses Delta Lake format for data storage.
- Creates Gold analytical tables:
  - Fact Order
  - Daily Sales
- Performs data-quality checks.
- Identifies null values and duplicate IDs.
- Validates non-negative item prices and payment values.
- Checks orphan order references.
- Generates JSON quality and execution reports.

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

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Execute the pipeline

```bash
python src/pipeline.py --input-dir data/sample --output-dir output
```

### 5. Review the output

The pipeline generates:

- Bronze Delta tables
- Silver Delta tables
- Gold Fact Order table
- Gold Daily Sales table
- Data-quality report
- Pipeline execution summary

## Validation Results

The initial local test using synthetic sample data completed successfully.

- Pipeline execution status: PASS
- Gold Fact Order records: 4
- Gold Daily Sales records: 4
- Data-quality checks: 7 passed

These results represent the initial sample-data test, not the full Olist dataset.

## Future Enhancements

- Integrate Azure Data Lake Storage Gen2.
- Implement Azure Databricks cloud processing.
- Add pipeline orchestration.
- Integrate Azure Monitor and Log Analytics.
- Develop Power BI dashboards for sales analytics.

## Author

**Naga Praveena**

Data Engineering | Python | SQL | PySpark | Delta Lake | Azure

GitHub: https://github.com/nagapraveena26

---

*This is an educational portfolio project. Local implementation and proposed cloud architecture are described separately to distinguish completed work from planned enhancements.*
