# Job Market Data Warehousing Solution using Scala & Spark
### Big Data & Techniques (BDT) Coursework Project

An enterprise-grade, end-to-end Big Data Warehousing solution for analyzing tech job market dynamics, salary compensation structures, technology skill demand, and workplace models.

Built with **Scala 2.12**, **Apache Spark 3.5**, **Ralph Kimball's Dimensional Modeling (Star Schema)**, and the **Medallion Architecture (Bronze &rarr; Silver &rarr; Gold)**.

---

## 🌟 Key Highlights & Features
- **Medallion Architecture:** Bronze (Raw Ingestion & Auditing) &rarr; Silver (Regex Salary Parsing & Normalization) &rarr; Gold (Dimensional Warehouse).
- **Kimball Dimensional Modeling:** 1 Central Fact table (`FactJobPostings`), 1 Bridge table (`FactJobSkills` for many-to-many skill resolution), and 6 Conformed Dimensions.
- **Spark Distributed Optimization:**
  - **Broadcast Hash Joins (`broadcast()`)** on dimension tables eliminating network shuffle.
  - **Columnar Parquet Storage** with Snappy compression and partition pruning.
  - **Adaptive Query Execution (AQE)** for partition coalescing.
- **Advanced OLAP Queries:** Window ranking (`DENSE_RANK()`), Time-Series Trends (`LAG()`), and Multi-dimensional Aggregations (`ROLLUP`).
- **Dual Run Modes:**
  - **Databricks Cloud Notebook:** Zero setup required, runs with 1 click in free Databricks Community Edition!
  - **Local Python Simulator:** Runs in 3 seconds on Windows using Python's standard library.
  - **Production SBT Project:** Standard Scala codebase with `build.sbt` and unit tests.

---

## 📂 Repository Layout

```
bdt/
├── README.md                                  <-- Project overview & quickstart
├── databricks/
│   └── JobMarket_DataWarehouse_Master.scala   <-- Master Databricks notebook (import directly)
├── data/
│   ├── raw_job_postings.csv                  <-- Generated 10,000-record dataset
│   └── raw_job_postings.json                 <-- JSON format of raw dataset
├── scripts/
│   ├── generate_job_data.py                  <-- Synthetic dataset generator
│   └── run_local_simulation.py               <-- Instant local test runner (zero pip dependencies)
├── scala_project/
│   ├── build.sbt                             <-- Standard SBT configuration
│   ├── project/
│   │   └── build.properties                  <-- SBT version 1.9.8
│   └── src/
│       ├── main/scala/com/bdt/jobmarket/
│       │   ├── JobMarketWarehouseApp.scala   <-- Main entrypoint class
│       │   ├── config/SparkSessionBuilder.scala
│       │   ├── models/DomainModels.scala
│       │   ├── etl/BronzeIngestion.scala
│       │   ├── etl/SilverTransformation.scala
│       │   ├── etl/GoldWarehouseLoader.scala
│       │   └── analytics/OLAPAnalytics.scala
│       └── test/scala/com/bdt/jobmarket/
│           └── TransformationSpec.scala      <-- ScalaTest unit test suite
└── docs/
    ├── ARCHITECTURE.md                       <-- Architecture & Star Schema ERD
    ├── DATABRICKS_GUIDE.md                   <-- Free Databricks setup walkthrough
    ├── PROJECT_REPORT.md                     <-- Complete academic project report
    └── VIVA_QUESTIONS.md                     <-- Top 25 Viva exam Q&A
```

---

## 🚀 Quick Start Guide

### Option 1: Run in Databricks Community Edition (Recommended for Demos)
1. Sign up for free at [community.cloud.databricks.com](https://community.cloud.databricks.com/).
2. Create a free compute cluster (`BDT-Spark-Cluster`, Runtime 13.3 LTS or 14.3 LTS).
3. Import the file `databricks/JobMarket_DataWarehouse_Master.scala` into your Workspace.
4. Attach to your cluster and click **Run All**!  
   *(The notebook automatically handles data generation, cleansing, star schema loading, and displays visual SQL charts!)*
5. See [docs/DATABRICKS_GUIDE.md](file:///c:/Users/shree/Downloads/bdt/docs/DATABRICKS_GUIDE.md) for screenshots and visual tips.

### Option 2: Run Local Simulation Right Now
To see the entire pipeline and all OLAP results immediately on your local machine:
```powershell
python scripts\run_local_simulation.py
```

### Option 3: Compile and Run Standard Scala SBT Project
```powershell
cd scala_project
sbt compile
sbt test
sbt "run ../data/raw_job_postings.csv ../warehouse/gold local[*]"
```

---

## 📊 Sample Analytical Insights Generated

### 1. Top In-Demand & Highest-Paying Technologies
| Technology | Category | Postings | Average Salary (USD) |
| :--- | :--- | :--- | :--- |
| **Apache Hive** | Distributed Query Engines | 1,015 | **\$152,436** |
| **Apache Airflow** | Workflow Orchestration | 1,030 | **\$150,643** |
| **Apache Flink** | Stream Processing | 1,010 | **\$149,871** |
| **Databricks / Delta Lake** | Unified Analytics | 1,068 | **\$148,376** |
| **Apache Spark & Scala** | Big Data Framework | 1,022 | **\$147,840** |

### 2. Workplace Flexibility Dynamics
- **Remote Roles:** 43.69% market share, average salary **\$147,131** (6.1% premium over on-site).
- **Hybrid Roles:** 28.60% market share, average salary **\$138,627**.
- **On-site Roles:** 27.71% market share, average salary **\$138,714**.

---

## 📚 Coursework Deliverables Included
- 📖 [Complete Project Report](file:///c:/Users/shree/Downloads/bdt/docs/PROJECT_REPORT.md)
- 📐 [Architecture & ERD Diagrams](file:///c:/Users/shree/Downloads/bdt/docs/ARCHITECTURE.md)
- 🎓 [Top 25 Viva Voce Q&A Preparation](file:///c:/Users/shree/Downloads/bdt/docs/VIVA_QUESTIONS.md)
- ☁️ [Databricks Execution Guide](file:///c:/Users/shree/Downloads/bdt/docs/DATABRICKS_GUIDE.md)
