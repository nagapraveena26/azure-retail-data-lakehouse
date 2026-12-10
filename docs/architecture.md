# Architecture notes

## Logical architecture

1. **Source:** Olist CSV files (orders, customers, order items, payments, reviews, products, sellers).
2. **Bronze:** copy each source CSV into a Delta table without business transformations.
3. **Silver:** cast numeric fields, parse timestamps, select relevant columns, and keep normalized entities.
4. **Gold:** aggregate order items, payments, and reviews separately by `order_id`; join those aggregates to orders and customers; create daily sales aggregates.
5. **Quality and audit:** create a JSON report with source counts, output counts, and rule outcomes.

## Why pre-aggregate before joining?

An order may have multiple items and multiple payment rows. Joining raw items and raw payments directly can multiply records (for example, 2 items × 2 payment rows = 4 joined rows). The pipeline first aggregates each child table to one row per order and only then joins to the order header. This protects order-level measures from join fan-out.

## Azure service mapping (not deployed by local run)

| Project layer | Free local implementation | Azure equivalent (design mapping) |
|---|---|---|
| Raw landing | `data/raw/` | ADLS Gen2 raw container |
| Bronze / Silver / Gold | Delta Lake folders | ADLS Gen2 + Delta tables / Azure Databricks |
| Transformations | Local PySpark | Azure Databricks |
| Scheduling | Manual command | Azure Data Factory or Databricks Workflows |
| Quality / run reports | JSON files | Databricks job output, Azure Monitor / Log Analytics |
| Analytics | Spark SQL | Power BI / SQL endpoint |

A real Azure deployment can incur charges. Do not create paid resources just to complete the local project.
