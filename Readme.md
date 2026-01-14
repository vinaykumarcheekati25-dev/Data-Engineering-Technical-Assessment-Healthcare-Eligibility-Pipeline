# Multi-Source Eligibility Ingestion System

## System Description
This solution provides a scalable ETL utility for normalizing heterogeneous healthcare eligibility files. It utilizes a centralized JSON configuration to abstract parsing logic from the execution engine, complying with ISO-8601 date standards and specific string formatting requirements.

## Execution Guide

### 1. Environment Setup
* **Engine**: Apache Spark (PySpark)
* **Dependencies**: Python 3.x, standard JSON library.

### 2. Deployment & Running
Place the source data files and `ingestion_config.json` in the root directory. Execute the job via spark-submit or direct python invocation:

```bash
python main.py