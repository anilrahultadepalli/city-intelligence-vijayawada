# City Intelligence – Vijayawada

An end-to-end Azure Data Engineering project that ingests, transforms, validates, and models weather and air-quality data for Vijayawada using Azure Data Factory, Azure Data Lake Storage Gen2, Azure Databricks, PySpark, and Delta Lake.

## Project Overview

This project builds a cloud-based data pipeline using the Medallion Architecture (Bronze, Silver, and Gold) to process data from the Open-Meteo Weather and Air Quality APIs.

The final Gold layer contains separate fact and dimension models for weather and air-quality analytics.

## Architecture

**Data Flow:**

Open-Meteo APIs → Azure Data Factory → ADLS Gen2 (Bronze) → Azure Databricks / PySpark (Silver) → Delta Lake (Gold)

**Azure Services and Technologies:**
- Azure Data Factory (ADF)
- Azure Data Lake Storage Gen2 (ADLS Gen2)
- Azure Databricks
- PySpark
- Delta Lake
- Unity Catalog
- Azure SQL Database
- Azure Logic Apps

## Medallion Architecture

### 1. Bronze Layer
- Ingested weather and air-quality JSON data from Open-Meteo APIs.
- Used Azure Data Factory for ingestion and pipeline orchestration.
- Stored raw API responses in ADLS Gen2.
- Configured scheduled triggers and parent-child pipeline execution.

### 2. Silver Layer
- Processed raw JSON data using PySpark.
- Flattened nested hourly arrays into structured records.
- Applied data type conversions and timestamp transformations.
- Implemented data cleaning, validation, and deduplication.
- Added ingestion metadata.
- Prepared separate cleaned datasets for weather and air quality.

### 3. Gold Layer
Designed dimensional models using a Star Schema approach.

**Weather tables**
- `fact_weather`
- `dim_weather_location`
- `dim_weather_datetime`

**Air Quality tables**
- `fact_air_quality`
- `dim_air_quality_location`
- `dim_air_quality_datetime`
- `dim_air_quality`

Gold tables are stored as Delta tables and registered in Unity Catalog.

Weather and air-quality datasets are modelled independently; a combined cross-source fact table is not part of the current implementation.

## Reliability and Failure Handling

Implemented or configured:
- ADF activity retry policies.
- Databricks error handling.
- Quarantine handling for problematic records.
- Azure SQL audit logging for pipeline execution status.
- Success and failure audit stored procedures.
- Azure Logic Apps email notification workflow.
- ADF failure-notification integration.
- Delta Lake MERGE-based writes for idempotent processing logic.

**Planned enhancement:**
- Azure Databricks Auto Loader with checkpointing for incremental file ingestion and recovery.

## Repository Structure

```text
city-intelligence-vijayawada/
├── architecture/
├── adf/
├── databricks/
│   ├── bronze_to_silver/
│   └── silver_to_gold/
├── sql/
├── documentation/
├── screenshots/
└── README.md
```

## Project Outcome

Built an end-to-end Azure data engineering workflow covering API ingestion, cloud storage, PySpark transformations, data quality validation, dimensional modelling, Delta Lake storage, pipeline auditing, and failure-handling configuration.

## Data Source

[Open-Meteo API](https://open-meteo.com/)

---

**Project:** City Intelligence – Vijayawada  
**Focus:** Azure Data Engineering | PySpark | Databricks | Delta Lake
