# Big Data Architecture & Dimensional Modeling Specification

## 1. Executive Summary
This document specifies the technical architecture, dimensional schema design, and Big Data processing pipeline for the **Job Market Data Warehousing Solution** built using **Scala** and **Apache Spark 3.x**.

---

## 2. High-Level Architecture (Medallion Pattern)

The data pipeline adopts the industry-standard **Medallion Architecture** to guarantee data quality, lineage, and high-performance querying:

```mermaid
flowchart LR
    A["Raw Data Ingestion\n(LinkedIn / Indeed / CSV / JSON)"] --> B["Bronze Layer\n(Raw Datastore with Ingest Metadata)"]
    B --> C["Silver Layer\n(Cleansing, Normalization, Salary Regex, Skills Explosion)"]
    C --> D["Gold Layer\n(Kimball Star Schema in Columnar Parquet)"]
    D --> E["OLAP & Analytics\n(Window Functions, CUBE, ROLLUP, BI Reports)"]
```

### Layer Details:
1. **Bronze Layer (Raw Storage & Auditing):**
   - Ingests raw data with explicit schema enforcement (`StructType`).
   - Appends audit columns: `_ingest_timestamp` and `_source_file`.
   - Preserves raw fidelity for complete replayability.
2. **Silver Layer (Cleansing & Standardization):**
   - **Salary Normalization:** Parses messy salary strings (hourly, K-notation, ranges, text like "Competitive") and normalizes to standardized annual USD metrics (`min_salary_usd`, `max_salary_usd`, `avg_salary_usd`).
   - **Location Cleansing:** Splits unstructured location strings into structured geographic attributes (`city`, `country`, `region`) and identifies remote roles.
   - **Skill Tokenization:** Splits multi-delimiter skill strings into structured arrays.
   - **Null Handling & Imputation:** Fills missing ratings with domain medians.
3. **Gold Layer (Enterprise Dimensional Model):**
   - Applies Ralph Kimball's Dimensional Modeling methodology.
   - Produces 1 Central Fact table, 1 Bridge table, and 6 Conformed Dimension tables.
   - Persisted as **Apache Parquet** with Snappy compression.

---

## 3. Kimball Star Schema & Entity-Relationship Model

```mermaid
erDiagram
    FACT_JOB_POSTINGS {
        long posting_key PK
        string job_id
        long company_key FK
        long role_key FK
        long location_key FK
        int posted_date_key FK
        long experience_key FK
        string employment_type
        string workplace_type
        double min_salary_usd
        double max_salary_usd
        double avg_salary_usd
        int applicants_count
        int years_of_experience
        boolean is_salary_disclosed
        boolean is_remote
        timestamp dw_load_timestamp
    }

    DIM_COMPANY {
        long company_key PK
        string company_name
        string industry
        string company_size
        double rating
    }

    DIM_JOB_ROLE {
        long role_key PK
        string job_title
        string role_category
        string seniority_level
    }

    DIM_LOCATION {
        long location_key PK
        string city
        string country
        string region
        boolean is_remote_friendly
    }

    DIM_DATE {
        int date_key PK
        date full_date
        int year
        int quarter
        string quarter_name
        int month
        string month_name
        int day
        int day_of_week
        string day_name
        boolean is_weekend
    }

    DIM_EXPERIENCE {
        long experience_key PK
        string experience_level
        int years_of_experience
        string experience_bracket
    }

    DIM_SKILL {
        long skill_key PK
        string skill_name
        string skill_category
    }

    FACT_JOB_SKILLS {
        string job_id FK
        long skill_key FK
    }

    DIM_COMPANY ||--o{ FACT_JOB_POSTINGS : "employs"
    DIM_JOB_ROLE ||--o{ FACT_JOB_POSTINGS : "classifies"
    DIM_LOCATION ||--o{ FACT_JOB_POSTINGS : "located_at"
    DIM_DATE ||--o{ FACT_JOB_POSTINGS : "posted_on"
    DIM_EXPERIENCE ||--o{ FACT_JOB_POSTINGS : "requires"
    FACT_JOB_POSTINGS ||--o{ FACT_JOB_SKILLS : "demands"
    DIM_SKILL ||--o{ FACT_JOB_SKILLS : "defines"
```

---

## 4. Dimensional Modeling Granularity & Design Principles

| Table Name | Type | Grain | Purpose |
| :--- | :--- | :--- | :--- |
| `fact_job_postings` | Fact (Accumulating / Transaction) | One row per unique job posting | Captures numeric metrics (salary, applicants, experience) with foreign keys to all dimensions. |
| `fact_job_skills` | Bridge / Factless Fact | One row per job posting and skill pair | Solves the **Many-to-Many** relationship between job postings and multi-valued required skills without duplicate fact rows. |
| `dim_company` | Conformed Dimension | One row per unique company & industry | Company intelligence, industry segmentation, ratings. |
| `dim_job_role` | Conformed Dimension | One row per unique role title & seniority | Role hierarchy, title standardization, categorization. |
| `dim_location` | Conformed Dimension | One row per unique geographic entity | Geographic rollups (City &rarr; Country &rarr; Region). |
| `dim_date` | Role-Playing Dimension | One row per calendar day | Temporal analytics, quarters, seasonality, weekends. |
| `dim_skill` | Dimension | One row per unique technological skill | Categorization of skills (Big Data, AI, Cloud, Languages). |
| `dim_experience` | Dimension | One row per seniority & experience year | Experience brackets (Entry, Mid, Senior, Principal). |

---

## 5. Big Data Performance Tuning & Spark Optimization

### 5.1 Broadcast Hash Join (`BroadcastHashJoinExec`)
In a distributed Spark cluster, standard joins (`SortMergeJoin`) require a costly network shuffle (`ShuffleExchange`), redistributing data across worker nodes by join key.
- Dimension tables (`dim_company`, `dim_location`, `dim_job_role`, `dim_date`) are small (< 10MB).
- We wrap them with `broadcast(...)` during the Gold fact table generation.
- **Result:** The driver broadcasts copies of dimension tables to each executor memory, eliminating network shuffle for the massive fact dataset and accelerating execution by 3x–8x.

### 5.2 Parquet Columnar Storage vs Row Storage (CSV/JSON)
1. **Column Pruning:** When an analytical query only reads `avg_salary_usd` and `role_category`, Spark only reads those specific binary column blocks from disk, skipping unused columns completely.
2. **Predicate Pushdown:** Parquet files store min/max statistics for each row group. Filters such as `WHERE is_remote = true` skip irrelevant blocks before decompression.
3. **High Compression:** Snappy compression on homogenous columnar data yields 60–75% storage savings compared to uncompressed CSV.

### 5.3 Catalyst Optimizer & Adaptive Query Execution (AQE)
- **Catalyst Engine:** Automatically optimizes the Logical Plan into an Optimized Physical Plan by reordering filter operations and pushing down projections.
- **Adaptive Query Execution (AQE):** In Spark 3.x, AQE dynamically coalesces small shuffle partitions and converts sort-merge joins into broadcast joins at runtime based on real-time shuffle statistics.
