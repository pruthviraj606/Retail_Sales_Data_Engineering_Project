# Retail Sales Data Engineering Project

## Project Overview

This project demonstrates an end-to-end retail sales data engineering workflow using AWS, Python, Databricks, PySpark, Delta Lake, and PostgreSQL.

The main objective is to ingest retail sales data, transform it using Medallion Architecture, generate business-level analytical tables, and store the final results in PostgreSQL.

## Technologies Used

- **AWS S3** – Raw data storage
- **Python** – Data ingestion and processing
- **Boto3** – AWS S3 interaction
- **Databricks** – Data processing platform
- **PySpark** – Data transformation
- **Delta Lake** – Data storage
- **PostgreSQL** – Analytical data storage
- **Git & GitHub** – Version control

## Dataset

**Dataset:** Sample Superstore

- Total Records: 9,994
- Total Columns: 21
- Domain: Retail Sales

## Project Architecture

The project follows Medallion Architecture:

### 1. Bronze Layer
- Loaded the raw retail sales CSV data into Databricks.
- Stored the ingested data as a Delta table.
- Bronze table: `bronze_sales`

### 2. Silver Layer
- Corrected CSV parsing issues.
- Standardized column names.
- Applied appropriate data types.
- Stored cleaned data as a Delta table.
- Silver table: `silver_sales`

### 3. Gold Layer
Created five analytical tables:

1. Sales by Region
2. Sales by Category
3. Monthly Sales
4. Sales by Sub-Category
5. Top 10 Products

## PostgreSQL Integration

Exported the five Gold analytical tables as CSV files and imported them into the PostgreSQL database.

**Database:** `retail_sales_db`

| Table | Records |
|---|---:|
| gold_sales_by_region | 4 |
| gold_sales_by_category | 3 |
| gold_monthly_sales | 48 |
| gold_sales_by_subcategory | 17 |
| gold_top_10_products | 10 |

**Total analytical records:** 82

## Project Folder Structure

```text
Retail_Sales_Data_Engineering_Project/
│
├── data/
├── notebooks/
│   ├── 01_Bronze_Layer.py
│   ├── 02_Silver_Layer.py
│   └── 03_Gold_Layer.py
│
├── python/
├── sql/
│   └── gold_tables.sql
│
├── screenshots/
└── README.md
```

## Key Learnings

- AWS S3 bucket and object management.
- Python and Boto3 for S3 interaction.
- PySpark DataFrame transformations.
- Databricks notebooks and Delta tables.
- Medallion Architecture.
- SQL table creation and analytical queries.
- PostgreSQL data import and validation.
- Git and GitHub project organization.

## Project Status

Completed the Bronze, Silver, and Gold transformations in Databricks and imported all five Gold tables into PostgreSQL.

**Note:** The Databricks Volume upload and PostgreSQL CSV import were performed manually. Full pipeline automation is a potential future enhancement.

## Author

Data Engineering Fresher

## Project Workflow

The project follows the Medallion Architecture:

1. **AWS S3 – Raw Layer:** Stored the original Superstore sales CSV dataset.
2. **Python & Boto3:** Connected to AWS S3 and read the dataset.
3. **Bronze Layer:** Loaded the raw sales data into a Databricks Delta table.
4. **Silver Layer:** Cleaned the data, corrected data types, and standardized column names.
5. **Gold Layer:** Created five analytical tables:
   - Sales by Region
   - Sales by Category
   - Monthly Sales
   - Sales by Sub-Category
   - Top 10 Products by Sales
6. **PostgreSQL:** Imported the Gold-layer CSV exports and verified the analytical tables using SQL.

**Note:** Dataset upload to Databricks and Gold-layer export/import to PostgreSQL were performed manually. Automation is a future enhancement.


## Project Screenshots

### AWS S3 Bucket
![AWS S3 Bucket](screenshots/aws_s3_bucket.png)

### Bronze Layer
![Bronze Layer](screenshots/bronze_layer.png)

### Silver Layer
![Silver Layer](screenshots/silver_layer.png)

### Gold Layer
![Gold Layer](screenshots/gold_layer.png)

### PostgreSQL Tables
![PostgreSQL Tables](screenshots/postgresql_tables.png)

### PostgreSQL Output
![PostgreSQL Output](screenshots/postgresql_output.png)