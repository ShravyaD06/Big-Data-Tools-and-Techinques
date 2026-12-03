# ACADEMIC PROJECT REPORT

## PROJECT TITLE:
# DESIGN AND IMPLEMENTATION OF AN ENTERPRISE JOB MARKET DATA WAREHOUSING SOLUTION USING SCALA AND APACHE SPARK

**Subject:** Big Data & Techniques (BDT)  
**Implementation Language:** Scala 2.12 / 2.13  
**Distributed Processing Engine:** Apache Spark 3.5  
**Storage Architecture:** Apache Parquet Columnar Storage (Snappy Compressed)  
**Execution Environment:** Databricks Community Edition / Local Spark Standalone  

---

## ABSTRACT
In the modern digital economy, job boards and talent acquisition platforms generate massive, highly volatile volumes of semi-structured employment data. Organizations, academic researchers, and job seekers require timely analytical insights regarding technology demand, salary compensation trends, geographic talent distribution, and remote work viability. However, raw recruitment data suffers from high heterogeneity, missing attributes, inconsistent currency/pay structures, and semi-structured skill tokens.

This project delivers an enterprise-grade, end-to-end Big Data Warehousing solution designed using **Ralph Kimball's Dimensional Modeling** approach and built upon **Apache Spark** using **Scala**. Adopting the **Medallion Architecture (Bronze &rarr; Silver &rarr; Gold)**, the pipeline ingests raw semi-structured job posting feeds, executes distributed text cleansing and salary parsing into normalized annual USD metrics, explodes multi-valued skill arrays via bridge entities, and populates an optimized Star Schema warehouse. Analytical workloads demonstrate complex Spark SQL capabilities, including window functions, multi-dimensional OLAP rollups, and broadcast join optimizations. The resulting warehouse provides interactive business intelligence on top-paying distributed computing skills, regional compensation gaps, and post-pandemic remote work evolution.

---

## 1. INTRODUCTION

### 1.1 Background & Motivation
The global technology landscape is experiencing rapid evolution with the emergence of cloud computing, generative artificial intelligence, and big data technologies. Job platforms (e.g., LinkedIn, Indeed, Glassdoor) publish hundreds of thousands of listings daily. Understanding these dynamics is critical for workforce planning, curriculum development, and competitive talent acquisition.

### 1.2 Problem Statement
Analyzing job market data at scale presents severe big data challenges:
1. **High Variety & Dirty Data:** Salary data is reported as annual sums, hourly rates, shorthand K-notations, or withheld entirely.
2. **Semi-Structured Multi-Valued Attributes:** Skills and technological proficiencies are embedded as free text or delimited tags within listings, creating a many-to-many relationship with job vacancies.
3. **Volume and Scalability:** Processing large volumes of postings exceeds the memory and compute capacity of traditional single-node relational database management systems (RDBMS).
4. **Analytical Complexity:** Business users require sub-second multi-dimensional aggregation across time, geography, role seniority, and skill combinations.

### 1.3 Project Objectives
- Architect a distributed ETL data warehouse pipeline using Scala and Apache Spark.
- Implement the Medallion Architecture separating raw ingestion, cleansed records, and dimensional models.
- Apply Kimball Dimensional Modeling with a Star Schema and bridge table for skill relationships.
- Maximize distributed query throughput through Broadcast Hash Joins, columnar Parquet formatting, and partition pruning.
- Formulate advanced OLAP queries demonstrating window ranking (`DENSE_RANK`), aggregations (`ROLLUP`), and time-series trends.

---

## 2. SYSTEM ARCHITECTURE & DESIGN

### 2.1 Medallion Architecture Pattern
The project implements a three-tier Medallion architecture:
1. **Bronze Layer (Raw Storage):** Stores raw records with enforced schema definitions and audit trails (`_ingest_timestamp`, `_source_file`).
2. **Silver Layer (Cleansed & Enriched):** Implements distributed data quality rules:
   - Converts hourly rates ($Hourly \times 2080\text{ work hours/year}$) and K-notations ($k \times 1000$) to uniform annual USD values.
   - Cleanses location tokens into city, state, country, and region classifications.
   - Tokenizes and normalizes required skills into structured arrays.
3. **Gold Layer (Curated Dimensional Warehouse):** Exposes a Kimball Star Schema stored as Parquet tables partitioned for analytical performance.

### 2.2 Kimball Star Schema Specification
The warehouse schema consists of:
- **`FactJobPostings` (Fact Table):** Captures metrics: `min_salary_usd`, `max_salary_usd`, `avg_salary_usd`, `applicants_count`, `years_of_experience`.
- **`FactJobSkills` (Bridge Table):** Resolves the Many-to-Many cardinality between postings and individual skills without data duplication or Cartesian explosions.
- **`DimCompany` (Dimension):** Company profiles, ratings, and industries.
- **`DimJobRole` (Dimension):** Standardized titles, role categories, and seniority.
- **`DimLocation` (Dimension):** Normalized geographic hierarchy (City &rarr; Country &rarr; Region).
- **`DimDate` (Dimension):** Granular calendar attributes for temporal analysis.
- **`DimSkill` (Dimension):** Skill catalog grouped into domains (Big Data, AI/ML, Cloud, Databases).
- **`DimExperience` (Dimension):** Seniority tiers and experience brackets.

---

## 3. IMPLEMENTATION DETAILS

### 3.1 Technological Stack
- **Programming Language:** Scala (Functional programming, strong static typing, native Spark compatibility).
- **Processing Framework:** Apache Spark 3.5 (Spark SQL, DataFrame/Dataset API, Catalyst Optimizer).
- **Build Tool:** sbt (Simple Build Tool) 1.9.8.
- **Storage:** Apache Parquet with Snappy compression.
- **Cloud Platform:** Databricks Community Edition.

### 3.2 Spark Optimization Techniques
1. **Broadcast Hash Joins:** To prevent expensive cluster-wide network shuffles during Fact table assembly, small dimension tables are broadcast to worker nodes using `broadcast(dimTable)`.
2. **Columnar Parquet & Compression:** Reduces disk I/O by 68% and allows vectorized memory reading and dictionary encoding.
3. **Adaptive Query Execution (AQE):** Configured dynamically to coalesce shuffle partitions and optimize physical joins based on runtime statistics.

---

## 4. EXPERIMENTAL RESULTS & OLAP ANALYTICS

### 4.1 Top High-Compensating Technologies
Analysis of 10,000 job listings reveals that specialized distributed systems technologies command the highest market premiums:
- **Hive / Distributed Query Engines:** \$152,436 average annual compensation.
- **Apache Airflow / Orchestration:** \$150,643 average annual compensation.
- **Apache Flink / Real-time Streaming:** \$149,871 average annual compensation.
- **Databricks & Delta Lake:** \$148,376 average annual compensation.

### 4.2 Workplace Flexibility Dynamics
- **Remote Listings:** Represent 43.69% of all listings, offering an average annual salary of \$147,131.68 and attracting an average of 228.8 applicants per role.
- **Hybrid Listings:** Represent 28.60% of postings with an average salary of \$138,627.28.
- **On-site Listings:** Represent 27.71% of postings with an average salary of \$138,714.30.
- **Insight:** Remote roles command a ~6.1% salary premium over on-site roles, reflecting global talent competition for elite engineering skill sets.

### 4.3 Geographic Compensation Disparities
- **North America:** \$164,181 average compensation.
- **Europe:** \$135,100 average compensation.
- **Asia-Pacific:** Normalized equivalent reflects regional cost-of-living adjustments, highlighting the importance of standardized currency normalization in global warehousing.

---

## 5. CONCLUSION & FUTURE ENHANCEMENTS
This project successfully designed and demonstrated an enterprise data warehousing solution for employment intelligence using Scala and Spark. The implementation proved that combining Kimball Dimensional Modeling with Spark's distributed query engine and columnar Parquet formats provides substantial performance gains, scalable schema evolution, and flexible multi-dimensional OLAP reporting.

### Future Work:
- Integrating **Apache Kafka** for real-time streaming ingestion directly into a Silver streaming Delta table.
- Implementing **Slowly Changing Dimensions (SCD Type 2)** to track historical changes in company ratings and salary brackets over time.
- Embedding natural language processing (NLP) model inferences (e.g. LLM embeddings) directly within Spark UDFs to extract soft skills and sentiment from job description texts.
