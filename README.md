# 🚀 Real-Time Banking Data Pipeline

## Kafka → MinIO → Airflow → Snowflake

An end‑to‑end modern **Data Engineering pipeline** that simulates
real‑time banking data, streams events through Kafka, stores them in a
data lake, and orchestrates incremental ingestion into Snowflake using
Apache Airflow.

------------------------------------------------------------------------

## 🧠 Project Overview

This project demonstrates a **production-style modern data stack** using
containerized infrastructure.

The system continuously generates synthetic banking data and processes
it through a complete data lifecycle:

-   Data generation
-   Event streaming
-   Data lake ingestion
-   Workflow orchestration
-   Cloud data warehouse loading

------------------------------------------------------------------------

## 🏗️ Architecture

Faker Generator\
↓\
PostgreSQL (OLTP Database)\
↓\
Kafka (Streaming Layer)\
↓\
Python Consumer\
↓\
MinIO (S3-Compatible Data Lake -- Bronze Layer)\
↓\
Apache Airflow\
↓\
Snowflake (RAW Data Warehouse Layer)

------------------------------------------------------------------------

## ⚙️ Tech Stack

  Layer              Technology
  ------------------ ---------------------------
  Data Generation    Python Faker
  Database           PostgreSQL
  Streaming          Apache Kafka (KRaft Mode)
  Data Lake          MinIO
  Orchestration      Apache Airflow
  Data Warehouse     Snowflake
  Containerization   Docker & Docker Compose
  Language           Python

------------------------------------------------------------------------

## 📂 Project Structure

    kafka-consumer-streaming/
    │
    ├── dags/
    │   └── minio_to_snowflake.py
    │
    ├── docker-compose.yml
    ├── Dockerfile
    ├── init.sql
    ├── requirements.txt
    ├── README.md
    ├── .gitignore
    └── .env (ignored)

------------------------------------------------------------------------

## 🔄 Data Flow Explained

### 1️⃣ Data Generation

A Python Faker script continuously inserts synthetic banking records
into PostgreSQL:

-   Customers
-   Accounts
-   Transactions

------------------------------------------------------------------------

### 2️⃣ Streaming Layer

Kafka captures database events and streams them in real time.

Example topics: - customers - accounts - transactions

------------------------------------------------------------------------

### 3️⃣ Data Lake (Bronze Layer)

A Kafka consumer writes streaming events into MinIO:

    banking/
    └── bronze/
        └── banking/
            └── accounts/YYYY/MM/DD/*.json

This represents the **Bronze layer** of the data lake.

------------------------------------------------------------------------

### 4️⃣ Orchestration with Airflow

Airflow DAG:

    minio_to_snowflake_raw_simple

Responsibilities: - Discover new files in MinIO - Load only new data
(incremental ingestion) - Upload files to Snowflake internal stage -
COPY INTO RAW tables - Track ingestion using LOAD_LOG table

------------------------------------------------------------------------

### 5️⃣ Snowflake Warehouse (RAW Layer)

Database:

    KAFKA_CONSUMER_STREAMING

Schema:

    RAW

Tables: - CUSTOMERS_RAW - ACCOUNTS_RAW - TRANSACTIONS_RAW - LOAD_LOG

Features: - JSON ingestion using VARIANT - Incremental loading -
Idempotent pipeline design

------------------------------------------------------------------------

## 🐳 Running the Project

### Start Infrastructure

    docker compose up -d

Services: - PostgreSQL - Kafka - MinIO - Apache Airflow - Airflow
Metadata Database

------------------------------------------------------------------------

### Airflow UI

http://localhost:8080

Login: - Username: admin - Password: admin12345

Trigger DAG:

    minio_to_snowflake_raw_simple

------------------------------------------------------------------------

### MinIO Console

http://localhost:9001

------------------------------------------------------------------------

## ❄️ Snowflake Setup

Create database and schema:

``` sql
CREATE DATABASE kafka_consumer_streaming;
CREATE SCHEMA RAW;
```

RAW tables store JSON payloads using Snowflake VARIANT columns.

------------------------------------------------------------------------

## ✅ Key Engineering Concepts Demonstrated

-   Event‑driven architecture
-   Streaming data ingestion
-   Data lake design
-   Workflow orchestration
-   Incremental loading
-   Idempotent pipelines
-   Containerized data infrastructure
-   Modern data platform architecture

------------------------------------------------------------------------

## 📈 Future Improvements

-   dbt transformations (Bronze → Silver → Gold)
-   Data quality validation
-   Kafka Schema Registry
-   CI/CD pipeline deployment
-   Cloud deployment (AWS/GCP/Azure)
-   Monitoring & alerting

------------------------------------------------------------------------

## 👨‍💻 Author

**Mahmudul Hasan**\
MSc Data Science --- University of Greenwich\
Aspiring Data Engineer

GitHub: https://github.com/datawithhasan

------------------------------------------------------------------------

## ⭐ Project Value

This project demonstrates hands‑on experience building a **real-world
data platform** similar to modern FinTech and enterprise data
architectures.

It showcases practical skills in: - Streaming systems - Data
orchestration - Cloud data warehousing - Modern data engineering
practices
