# Retail-Analytics

# Design and Implementation of an Incremental Medallion Architecture for Retail Analytics

## Project Overview

Retail businesses generate large volumes of transaction data that are typically delivered to analytics platforms in periodic batches. As data volumes increase, repeatedly processing the entire dataset during every refresh can lead to higher computational costs, longer processing times and difficulties in managing duplicate or repeated data deliveries.

This project focuses on designing and implementing an **Incremental Medallion Architecture** using Databricks, Apache Spark (PySpark), Delta Lake and SQL. The objective is to process newly arriving retail data efficiently while maintaining data accuracy, consistency and reliability. The incremental approach is also evaluated against a conventional full-refresh processing method.

## Dataset

The project uses the **dunnhumby – The Complete Journey** retail dataset, containing:

- 2,595,732 transaction records.
- 2,500 households.
- 102 weeks of retail transaction history.

Since the original dataset is static, it is divided into 102 weekly batches to simulate periodic data arrivals in a real-world retail environment.

To test the pipeline under different data conditions, controlled scenarios are introduced, including duplicate records, repeated batch deliveries, missing keys, invalid values, unknown products and out-of-order batch arrivals. A batch manifest maintains details of these scenarios and their expected outcomes for validation.

## Architecture and Implementation

The solution follows the Medallion Architecture, consisting of three processing layers:

### 1. Bronze Layer – Raw Data Ingestion
- Ingests incoming weekly transaction batches into Delta tables.
- Maintains a batch ledger to track successfully processed batches.
- Uses content fingerprinting to identify previously delivered or replayed batches.
- Prevents unnecessary reprocessing of already ingested data.

### 2. Silver Layer – Data Cleaning and Validation
- Applies data validation rules, including null-aware checks.
- Identifies invalid and incomplete transaction records.
- Stores rejected records in a quarantine table along with corresponding rejection reason codes.
- Performs duplicate detection and removal through a two-stage deduplication process.

### 3. Gold Layer – Analytical Data Model
- Builds analytical dimensions for dates, products and households.
- Generates weekly business KPI tables covering daily sales, product revenue and category performance.
- Uses incremental refresh logic to recompute only the affected weeks when new batches arrive, rather than rebuilding the complete analytical dataset.

## Validation and Current Progress

All three Medallion layers have been implemented and verified at the current stage of the project.

Key validation results include:

- Silver and Gold layer outputs match independently calculated reference values from the original source dataset.
- Controlled data-quality scenarios are tested against the expected outcomes recorded in the batch manifest.
- Repeated batch deliveries do not create unintended duplicate data.
- Repeated pipeline executions maintain consistent results.
- Simulated failures do not leave the processed tables in an inconsistent state.

## Technology Stack

- **Platform:** Databricks
- **Programming Language:** Python
- **Data Processing:** Apache Spark, PySpark
- **Storage Format:** Delta Lake
- **Query Language:** Spark SQL
- **Architecture:** Medallion Architecture (Bronze, Silver and Gold)
- **Dataset:** dunnhumby – The Complete Journey
