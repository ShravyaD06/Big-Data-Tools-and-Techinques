# Big Data & Techniques: Viva Voce & Oral Exam Preparation Guide

This guide compiles the **Top 25 Viva Questions** professors commonly ask during Big Data, Spark, and Data Warehousing project evaluations, accompanied by model answers grounded in this project.

---

### Q1: Why did you choose Scala and Apache Spark over traditional databases (like MySQL or PostgreSQL)?
**Answer:**
Traditional RDBMS are single-node systems bounded by disk I/O, vertical scaling limits, and row-oriented storage, making them inefficient for terabyte-scale analytical queries. Apache Spark provides distributed, in-memory computation across a cluster of nodes. Scala is the native language in which Spark is written, offering superior type safety, functional programming paradigms, and zero JVM-wrapper overhead compared to PySpark.

---

### Q2: What is the difference between RDD, DataFrame, and Dataset in Spark?
**Answer:**
- **RDD (Resilient Distributed Dataset):** The low-level distributed collection of JVM objects. Offers fine-grained control but lacks schema awareness and optimization by the Catalyst optimizer.
- **DataFrame:** A distributed collection of data organized into named columns (conceptually like a relational table). Untyped at compile-time (Row objects), but highly optimized via Catalyst and Tungsten.
- **Dataset (Scala only):** Strongly typed at compile-time (`Dataset[T]`), combining the type safety of RDDs with the Catalyst query optimization and off-heap Tungsten binary encoding of DataFrames.

---

### Q3: What is the Medallion Architecture, and how did you implement it?
**Answer:**
The Medallion Architecture organizes data into three refinement layers:
1. **Bronze (Raw):** Ingests raw CSV/JSON records, validates schema, and adds audit metadata (`_ingest_timestamp`, `_source_file`).
2. **Silver (Cleaned & Standardized):** Deduplicates records, parses unstructured salary text into normalized annual USD metrics, extracts geographic entities, and tokenizes skill arrays.
3. **Gold (Curated Business Layer):** Models data into a Kimball Star Schema with surrogate keys and stores it in optimized columnar Parquet format for OLAP querying.

---

### Q4: Explain the difference between a Star Schema and a Snowflake Schema. Which did you choose and why?
**Answer:**
- In a **Star Schema**, all dimension tables are denormalized and link directly to the central Fact table via foreign keys.
- In a **Snowflake Schema**, dimension tables are normalized into sub-dimensions (e.g., `DimCity` &rarr; `DimState` &rarr; `DimCountry`).
- **Our Choice:** We chose the **Star Schema** because denormalized dimensions require fewer table joins during analytical queries, dramatically reducing network shuffling in a distributed Spark environment.

---

### Q5: How did you handle the Many-to-Many relationship between Job Postings and Skills?
**Answer:**
A single job posting requires multiple skills, and a single skill appears in thousands of postings. Instead of repeating the entire job posting row (which would distort additive metrics like salary and applicant counts) or storing arrays (which violates 1NF and impedes indexing), we implemented a **Bridge / Factless Fact Table (`fact_job_skills`)**. It maps `job_id` directly to `skill_key`, allowing flexible filtering and aggregation without Cartesian inflation.

---

### Q6: What is a Surrogate Key, and why is it preferred over Natural Keys in Data Warehousing?
**Answer:**
A **Natural Key** is a business identifier from the source system (e.g., `job_id = "JOB-10001"`).  
A **Surrogate Key** is an artificially generated numeric key (e.g., `Long` or integer hash) produced inside the warehouse.
- **Reasons for Surrogate Keys:**
  1. Shield the warehouse from source system changes or key reassignment.
  2. Substantially smaller in memory and storage (4–8 bytes vs variable-length strings).
  3. Accelerates join performance in Spark by enabling integer comparison rather than string hashing.

---

### Q7: What is a Broadcast Hash Join, and why is it crucial for your project?
**Answer:**
Normally, joining two large distributed DataFrames triggers a **Sort-Merge Join**, which requires a **Shuffle**—sending partitions across the cluster network so matching keys land on the same worker node.  
In our warehouse, the dimension tables (`dim_company`, `dim_job_role`, `dim_location`, `dim_date`) are small (< 10MB). By wrapping them with `broadcast(...)`, Spark sends a complete copy of the dimension table to every executor once. The large Fact dataset remains undisturbed on its local partition, completely eliminating network shuffling.

---

### Q8: What is Lazy Evaluation in Spark?
**Answer:**
Spark operations are divided into:
1. **Transformations (Lazy):** `map`, `filter`, `select`, `join`, `groupBy`. These do not execute immediately; instead, Spark constructs a **Directed Acyclic Graph (DAG)** of execution plans.
2. **Actions (Eager):** `count()`, `show()`, `collect()`, `write.parquet()`. Trigger the actual execution of the DAG.
- **Benefit:** Lazy evaluation allows the **Catalyst Optimizer** to inspect the entire lineage, reorder operations, filter early (predicate pushdown), and combine transformations into single-stage pipelines.

---

### Q9: What is the Catalyst Optimizer?
**Answer:**
The Catalyst Optimizer is Spark's query optimization engine. It operates in four phases:
1. **Analysis:** Resolves table and column names against the catalog.
2. **Logical Optimization:** Applies rule-based optimizations (e.g., predicate pushdown, projection pruning, constant folding).
3. **Physical Planning:** Generates multiple physical execution strategies (e.g., BroadcastHashJoin vs SortMergeJoin) and uses a cost-based model to pick the cheapest plan.
4. **Code Generation (Tungsten):** Compiles the winning physical plan into bytecode for execution directly on bare metal/off-heap memory.

---

### Q10: Why did you choose Apache Parquet over CSV for the Gold layer?
**Answer:**
1. **Columnar Layout:** Parquet stores data column-by-column rather than row-by-row. Queries requesting only 3 columns read only those 3 binary blocks, skipping unused columns entirely.
2. **Compression:** Snappy compression achieves 60–75% size reduction due to similar data types clustered contiguously.
3. **Embedded Metadata & Statistics:** Each Parquet file footer stores min/max statistics per row group, enabling **data skipping** (predicate pushdown) before decompressing blocks.
4. **Strong Schema Enforcement:** Column types and nullability are preserved natively, unlike CSV where everything is plain text.

---

### Q11: What is the difference between Narrow and Wide Transformations?
**Answer:**
- **Narrow Transformation:** Each partition of the parent RDD is used by at most one partition of the child RDD (e.g., `map`, `filter`, `select`). Does not require data to be shuffled across nodes.
- **Wide Transformation:** Multiple child partitions depend on data from multiple parent partitions (e.g., `groupByKey`, `reduceBy`, `join`, `distinct`). Requires a **Shuffle Exchange** across the network, which is the most expensive operation in distributed computing.

---

### Q12: How do Window Functions work in Spark SQL? Name the ones used in your project.
**Answer:**
Window functions perform calculations across a specified group of rows (a "window") related to the current row, without collapsing the individual rows into a single summary output (unlike `GROUP BY`).
In our project:
- `DENSE_RANK() OVER (PARTITION BY role_category ORDER BY avg_salary DESC)`: Ranks job titles by salary within their respective department without skipping ranks.
- `LAG(current_postings, 1) OVER (ORDER BY year, quarter)`: Retrieves the previous quarter's posting count to calculate quarter-over-quarter hiring growth rate.

---

### Q13: What is the difference between `GROUP BY`, `ROLLUP`, and `CUBE`?
**Answer:**
- `GROUP BY (A, B)`: Produces aggregations at exactly the $(A, B)$ level.
- `ROLLUP (A, B)`: Produces hierarchical sub-totals: $(A, B)$, $(A)$, and Grand Total. (Used in our project for Country &rarr; Region &rarr; Global).
- `CUBE (A, B)`: Produces all possible combinations of grouping sets: $(A, B)$, $(A)$, $(B)$, and Grand Total ($2^N$ combinations).

---

### Q14: What is Adaptive Query Execution (AQE)?
**Answer:**
Introduced in Spark 3.0 and enabled by default in modern Spark:
AQE re-optimizes query execution plans based on runtime statistics gathered at shuffle stage boundaries. It can:
1. Automatically coalesce small shuffle partitions into larger ones to avoid thousands of tiny tasks.
2. Dynamically convert a Sort-Merge Join into a Broadcast Join if the actual filtered size of a table turns out to be below the broadcast threshold.
3. Dynamically handle data skew in shuffle partitions by splitting oversized partitions.

---

### Q15: How did you test your Spark pipeline?
**Answer:**
We wrote unit tests using **ScalaTest** (`TransformationSpec.scala`) that initialize a local lightweight SparkContext (`local[1]`), pass deterministic raw test rows with messy salary strings (e.g., `"$50 - $70 / hr"`), and assert that the output contains normalized annual values (`104,000.0` and `145,600.0`) within floating-point tolerance bounds.
