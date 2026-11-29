# Azure Banking Customer 360 & Transaction Intelligence Platform

## Project Overview
An enterprise banking data engineering portfolio demonstrating Customer 360 using PySpark and an Azure-targeted medallion architecture.

## Business Problem
Banking data is fragmented across customer, account, transaction, card and loan systems.

## Solution
Generate synthetic data, validate banking records, quarantine invalid records and build trusted analytical datasets.

## Target Architecture
Sources → Azure Data Factory → ADLS Gen2 Bronze → PySpark Silver → Gold Customer 360 → Azure SQL / Power BI

Azure services are planned, not yet deployed.

## Implemented Components
- Synthetic banking data generation
- Controlled data quality issue injection
- Python data quality engine
- PySpark transaction processing
- Valid, quarantine and audit outputs

## Technology Stack
Python, PySpark 4.0, Git, Azure (target)

## Local Setup
Requires Python, Java 17 and PySpark.

Run these commands from the repository root:

    python -m venv .venv
    source .venv/bin/activate
    pip install pyspark==4.0.0
    python ingestion/generate_banking_data.py
    python ingestion/inject_banking_data_issues.py
    python ingestion/data_quality_engine.py
    python ingestion/pyspark_banking_processing.py

## Roadmap
- [x] Synthetic data generation
- [x] Data quality validation
- [x] Local Spark transaction processing
- [ ] Bronze and Silver layers
- [ ] Gold Customer 360
- [ ] CDC and SCD Type 2
- [ ] Azure integration
- [ ] Security and monitoring

## Data Disclaimer
All datasets are synthetic. No real banking customer data is used.
