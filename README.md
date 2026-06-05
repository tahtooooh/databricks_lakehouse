# Databricks Lakehouse — Medallion Architecture Pipeline

A complete data pipeline implementing the **Bronze → Silver → Gold** medallion architecture on **Databricks Free Edition**, using **PySpark**, **Delta Lake**, and **Unity Catalog**.

## Architecture

```
┌─────────┐     ┌─────────┐     ┌─────────┐
│  BRONZE │ ──> │  SILVER │ ──> │   GOLD  │
│  Raw    │     │ Cleaned │     │ Star    │
│  Ingestion  │     │ Enriched│     │ Schema  │
└─────────┘     └─────────┘     └─────────┘
```

### Bronze Layer
- Ingests 6 CSV files (ERP + CRM) into raw Delta tables
- Source: Unity Catalog Volume (`/Volumes/workspace/default/my_data/datasets/`)
- Target: `bike_project.bronze.bronze_*`

### Silver Layer
- Cleans and standardizes data with 6 transformation modules:
  - **CRM Customers**: Deduplication, gender normalization, marital status
  - **CRM Products**: Category extraction, end-date LEAD(), product line mapping
  - **CRM Sales**: Date parsing (Excel serial + yyyyMMdd), price recalculation
  - **ERP Customers**: NAS prefix removal, null future dates, gender normalization
  - **ERP Locations**: Country standardization, CID prefix cleanup
  - **ERP Categories**: Pass-through enrichment
- Target: `bike_project.silver.*`

### Gold Layer
- Star schema for analytics:
  - `dim_customers` — customer dimension (surrogate key)
  - `dim_products` — product dimension (surrogate key, active filter)
  - `fact_sales` — sales fact table (foreign keys, business indicators)
- Target: `bike_project.gold.*`

## Tech Stack

| Technology | Purpose |
|---|---|
| **Databricks** | Unified analytics platform (Free Edition) |
| **Apache Spark / PySpark** | Distributed data processing |
| **Delta Lake** | ACID transactions, time travel, schema evolution |
| **Unity Catalog** | Centralized data governance |
| **Python** | Pipeline development |

## Project Structure

```
├── bronze/          # Bronze layer SQL DDL & load scripts
├── silver/          # Silver layer SQL DDL & load scripts
├── gold/            # Gold layer SQL DDL & load scripts
├── datasets/        # Source CSV files (ERP + CRM)
├── databricks_notebook.py  # Full PySpark notebook (all layers)
└── upload_to_databricks.py # Script to upload CSVs to Unity Catalog
```

## Getting Started

1. Upload datasets to a Databricks Unity Catalog Volume
2. Run `databricks_notebook.py` sequentially:
   - Bronze cells → load raw data
   - Silver cells → clean and transform
   - Gold cells → build star schema
3. Query `bike_project.gold.*` tables for analytics

## Key Features

- End-to-end medallion architecture on serverless Databricks
- Handles real-world data issues: Excel serial dates, missing values, inconsistent codes
- Idempotent Delta writes (overwrite mode)
- Ready for BI dashboards via Databricks Dashboard or any SQL client
