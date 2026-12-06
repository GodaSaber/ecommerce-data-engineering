<h1 align="center">🛒 Olist E-Commerce Data Engineering Project</h1>

<p align="center">
  An end-to-end ETL pipeline using <b>PySpark</b>, <b>Docker</b> and <b>PostgreSQL</b>,<br>
  built on the <b>Medallion Architecture</b> (Bronze → Silver → Gold).
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.10+-blue?logo=python&logoColor=white" alt="Python">
  <img src="https://img.shields.io/badge/Apache%20Spark-PySpark-E25A1C?logo=apachespark&logoColor=white" alt="Spark">
  <img src="https://img.shields.io/badge/PostgreSQL-Data%20Warehouse-336791?logo=postgresql&logoColor=white" alt="PostgreSQL">
  <img src="https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white" alt="Docker">
  <img src="https://img.shields.io/badge/Format-Parquet-50ABF1" alt="Parquet">
</p>

---

## 📑 Table of Contents

- [Overview](#-overview)
- [Key Features](#-key-features)
- [Architecture](#️-architecture)
- [Tech Stack](#️-tech-stack)
- [Dataset](#-dataset)
- [ETL Pipeline](#-etl-pipeline)
- [Data Model](#-data-model-gold-layer)
- [Project Structure](#-project-structure)
- [Getting Started](#-getting-started)
- [Sample Analytical Queries](#-sample-analytical-queries)
- [Results](#-results)
- [Troubleshooting](#-troubleshooting)
- [Future Improvements](#-future-improvements)
- [What I Learned](#-what-i-learned)
- [Author](#-author)

---

## 📌 Overview

This project builds a scalable data processing workflow on the
[Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).
It extracts raw CSV files, cleans and validates them with Apache Spark, models them into a
**star schema**, and loads the result into a **PostgreSQL Data Warehouse** ready for analytics and reporting.

The whole environment (Spark master, two workers and PostgreSQL) runs locally with a single
`docker compose` command.

## ✨ Key Features

- **Medallion Architecture** with clear Bronze, Silver and Gold layers
- **Distributed processing** on a local Spark cluster (1 master + 2 workers)
- **Columnar storage** in Parquet for fast reads and smaller files
- **Data quality checks**: deduplication, null filtering, type casting, ID validation
- **Dimensional modeling**: 5 dimension tables and 4 fact tables
- **JDBC load** from Spark to PostgreSQL
- **Logging** for every layer (`pipeline.log`, `silver_pipeline.log`, `gold_pipeline.log`)
- **Fully containerized**, reproducible on any machine with Docker

## 🏗️ Architecture

```mermaid
flowchart TD
    A[Olist Dataset<br/>9 CSV files] --> B[Bronze Layer<br/>Raw data, CSV → Parquet]
    B --> C[Silver Layer<br/>Cleaning, Transformation, Validation]
    C --> D[Gold Layer<br/>Fact & Dimension tables]
    D --> E[(PostgreSQL<br/>Data Warehouse)]
    E --> F[Analytics & Reporting]
```

| Layer | Purpose | Format |
|---|---|---|
| 🥉 Bronze | Raw copy of the source data, no business logic | Parquet |
| 🥈 Silver | Cleaned, validated and typed data | Parquet |
| 🥇 Gold | Business-ready fact and dimension tables | Parquet → PostgreSQL |

## 🛠️ Tech Stack

| Technology | Purpose |
|---|---|
| Python | Pipeline development |
| PySpark / Apache Spark | Distributed data processing and transformation |
| Docker & Docker Compose | Containerization and multi-container orchestration |
| PostgreSQL | Data Warehouse |
| JDBC | Spark-to-PostgreSQL connection |
| Parquet | Efficient columnar storage |
| Git & GitHub | Version control |

## 📂 Dataset

The [Olist Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
contains orders placed on the Olist marketplace. It is made up of nine files:

| # | File | Description |
|---|---|---|
| 1 | Customers | Customer IDs and locations |
| 2 | Geolocation | Zip codes with latitude and longitude |
| 3 | Order Items | Items purchased in each order |
| 4 | Order Payments | Payment methods and values |
| 5 | Order Reviews | Customer review scores and comments |
| 6 | Orders | Order status and timestamps |
| 7 | Products | Product attributes |
| 8 | Sellers | Seller IDs and locations |
| 9 | Product Category Name Translation | Portuguese → English category names |

> Download the CSV files and place them in the `dataset/` folder before running the pipeline.

## 🔄 ETL Pipeline

### 1. Bronze Layer: Ingestion

- Reads the nine raw CSV files with PySpark
- Converts them to Parquet and stores them in the Bronze layer
- Logs every ingestion step to `pipeline.log`

### 2. Silver Layer: Cleaning and Transformation

| Operation | Description |
|---|---|
| Deduplication | Removes duplicate records |
| Null handling | Drops rows missing critical values |
| Type casting | Converts date columns to timestamps |
| Validation | Checks that key identifiers are valid |
| Dataset-specific rules | Custom transformation function per dataset |

Cleaned data is saved as Parquet and logged to `silver_pipeline.log`.

### 3. Gold Layer: Dimensional Modeling

Silver data is reshaped into a **star schema** for analytical queries (see the next section).

### 4. Load to PostgreSQL

Gold tables are written to PostgreSQL through JDBC, ready for BI tools and SQL analysis.

## 🧩 Data Model (Gold Layer)

| Type | Tables |
|---|---|
| **Dimensions** | `dim_customers`, `dim_products`, `dim_sellers`, `dim_geolocation`, `dim_product_categories` |
| **Facts** | `fact_orders`, `fact_order_items`, `fact_order_payments`, `fact_order_reviews` |

> 📸 *Add your ERD / star-schema diagram here:* `![Data Model](docs/data_model.png)`

## 📁 Project Structure

```text
ecommerce-data-engineering/
│
├── dataset/                  # Raw Olist CSV files
├── Ingestion/
│   ├── bronze/               # Bronze layer output (Parquet)
│   └── silver/               # Silver layer output (Parquet)
│
├── config.py                 # Paths, Spark and database settings
├── bronze.py                 # Bronze layer: CSV → Parquet
├── silver.py                 # Silver layer: cleaning and validation
├── gold.py                   # Gold layer: modeling and load to PostgreSQL
│
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
│
├── pipeline.log
├── silver_pipeline.log
├── gold_pipeline.log
│
└── README.md
```

## 🚀 Getting Started

### Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (includes Docker Compose)
- [Git](https://git-scm.com/)
- About 4 GB of free RAM for the Spark containers

### 1. Clone the repository

```bash
git clone https://github.com/GodaSaber/ecommerce-data-engineering.git
cd ecommerce-data-engineering
```

### 2. Add the dataset

Download the CSV files from [Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)
and place them in the `dataset/` folder.

### 3. Start the containers

```bash
docker compose up -d --build
docker compose ps        # all services should be "running"
```

### 4. Run the pipeline

```bash
docker exec -it spark-master bash
```

Then, inside the container, run the layers in order:

```bash
python /app/bronze.py
python /app/silver.py
python /app/gold.py
```

### 5. Explore the Data Warehouse

```bash
docker exec -it postgres psql -U spark -d warehouse
```

```sql
\dt
SELECT * FROM fact_orders LIMIT 10;
```

### 6. Stop the environment

```bash
docker compose down        # add -v to also remove the database volume
```

## 📊 Sample Analytical Queries

> Adjust column names to match your Gold schema.

**Orders by status**

```sql
SELECT order_status, COUNT(*) AS total_orders
FROM fact_orders
GROUP BY order_status
ORDER BY total_orders DESC;
```
 ![Orders by status](docs/count_order_status.png)

**Top 10 product categories by revenue**

```sql
SELECT c.product_category_name_english AS category,
       ROUND(SUM(i.price)::numeric, 2)   AS revenue
FROM fact_order_items i
JOIN dim_products p            ON i.product_id = p.product_id
JOIN dim_product_categories c  ON p.product_category_name = c.product_category_name
GROUP BY category
ORDER BY revenue DESC
LIMIT 10;
```
![Top 10 product categories by revenue](docs/Top_10_product_categories_by_revenue.png)

**Average review score by month**

```sql
SELECT DATE_TRUNC('month', review_creation_date) AS month,
       ROUND(AVG(review_score)::numeric, 2)      AS avg_score
FROM fact_order_reviews
GROUP BY month
ORDER BY month;
```

## 📸 Results

Add screenshots here to show the pipeline working:

| Spark UI (`localhost:8080`) | Tables in PostgreSQL |
|---|---|
| `![Spark UI](docs/spark_ui.png)` | `![Tables](docs/postgres_tables.png)` |

## 🧰 Troubleshooting

| Problem | Likely cause and fix |
|---|---|
| `Connection refused` to PostgreSQL | The container is still starting. Wait a few seconds, then check `docker compose logs postgres`. |
| `ClassNotFoundException: org.postgresql.Driver` | The JDBC driver jar is missing. Make sure it is added to the Spark classpath in the `Dockerfile` or `spark-submit` options. |
| `File not found` in Bronze | The CSV files are not in `dataset/`, or the paths in `config.py` are wrong. |
| Spark job runs out of memory | Increase Docker Desktop memory, or reduce the worker memory settings in `docker-compose.yml`. |

## 🔮 Future Improvements

- [ ] Orchestrate the pipeline with **Apache Airflow**
- [ ] Add **incremental loading** instead of full reloads
- [ ] Add automated **data quality tests** (e.g. Great Expectations)
- [ ] Add **unit tests** for the transformation functions
- [ ] Set up **CI/CD** with GitHub Actions
- [ ] Build a **dashboard** (Power BI, Metabase or Superset) on top of the warehouse

## 🎯 What I Learned

- Building an end-to-end ETL pipeline
- Working with Apache Spark and PySpark
- Applying the Medallion Architecture
- Processing data with Parquet
- Designing a dimensional Data Warehouse with fact and dimension tables
- Containerizing applications with Docker and Docker Compose
- Connecting Spark to PostgreSQL using JDBC
- Implementing logging and error handling in data pipelines

## 👨‍💻 Author

**Goda Saber**
Computer Engineering Graduate | Aspiring Data Engineer

[![GitHub](https://img.shields.io/badge/GitHub-GodaSaber-181717?logo=github)](https://github.com/GodaSaber)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-Goda%20Saber-0A66C2?logo=linkedin)](https://linkedin.com/in/goda-saber-426532287)

---

⭐ If you find this project useful, consider giving it a star!
