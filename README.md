# Healthcare Claims Data Pipeline

A PySpark-based ETL pipeline for processing synthetic healthcare claims data. The project demonstrates data ingestion, validation, transformation, and analytical processing using a Medallion architecture, with a Databricks implementation for automated execution and SQL-based analysis.

## Overview

The pipeline processes claims data through three stages: raw ingestion, validation and standardization, and analytical aggregation. It was developed locally using PySpark and subsequently integrated with Databricks to demonstrate distributed data processing, Delta Lake storage, and workflow orchestration.

The project currently uses synthetic datasets representing claims from a single hospital. Multiple datasets are processed independently through the same workflow, allowing the pipeline to handle different input files without requiring separate processing logic.

## Technologies

- **Python** – Pipeline implementation and data processing.
- **PySpark** – Distributed data transformations and validation.
- **SQL / Spark SQL** – Analytical queries, aggregations, and window functions.
- **Databricks** – Cloud-based execution and workflow orchestration.
- **Delta Lake** – Storage for processed data and support for table operations.
- **pytest / Hypothesis** – Unit, integration, and property-based testing.
- **Git / GitHub** – Version control and project management.

## Architecture

The pipeline follows a Medallion architecture with three layers:

| Layer | Responsibility | Output |
|---|---|---|
| Bronze | Ingests raw claims data while preserving source information. | Raw claims Delta tables |
| Silver | Validates and standardizes claims, separating invalid records with rejection reasons. | Validated and rejected claims |
| Gold | Aggregates validated claims for analytical use. | Provider performance, monthly claims, and procedure analytics |

### Bronze: Ingestion
Raw claims data is loaded into Spark DataFrames and written to Delta tables. Each input dataset is stored independently, preserving the original records for downstream processing.

### Silver: Validation
Claims are checked for missing required fields, invalid monetary values, invalid statuses, and duplicate claim IDs. Valid records are standardized and written to Silver tables, while rejected records are stored separately with rejection reasons.

### Gold: Transformation
Validated claims are aggregated into analytical tables covering provider performance, monthly claims, and procedure analytics. These transformations calculate metrics such as claim counts, billed amounts, approved amounts, and approval rates.

## Databricks Workflow

A Databricks Job automates processing through three stages:

1. **Discovery:** Identifies available CSV datasets in the Databricks Volume.
2. **Iteration:** Uses a For each task to process every discovered dataset.
3. **Processing:** Runs Bronze ingestion, Silver validation, and Gold transformations sequentially for each dataset.

The workflow uses parameterized notebooks so the same processing logic can be applied to multiple input files. Each dataset produces its own Bronze, Silver, and Gold tables
