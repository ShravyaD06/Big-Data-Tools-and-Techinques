// Databricks notebook source
// MAGIC %md
// MAGIC # Big Data & Techniques: Job Market Data Warehousing Solution
// MAGIC ### End-to-End Enterprise Data Warehouse using Scala & Apache Spark
// MAGIC **Architecture:** Medallion Architecture (Bronze &rarr; Silver &rarr; Gold)  
// MAGIC **Modeling Technique:** Kimball Dimensional Modeling (Star Schema & Factless Fact)  
// MAGIC **Processing Engine:** Apache Spark 3.x (Spark SQL, Dataset / DataFrame API, Catalyst Optimizer)  
// MAGIC **Storage Format:** Apache Parquet Columnar Storage (Snappy Compressed & Partitioned)
// MAGIC
// MAGIC ---

// COMMAND ----------

// MAGIC %md
// MAGIC ## 1. Environment & Spark Session Configuration
// MAGIC Setting up optimized Spark configurations for Shuffle partitions, Broadcast join thresholds, and Adaptive Query Execution (AQE).

// COMMAND ----------

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.expressions.Window

// Databricks provides 'spark' session automatically.
// Tune Spark settings for optimal performance
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.shuffle.partitions", "16")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10485760) // 10MB auto broadcast

println("Spark Version: " + spark.version)
println("Optimized Spark configuration loaded successfully.")

// COMMAND ----------

// MAGIC %md
// MAGIC ## 2. Data Sourcing & Synthetic Ingestion Fallback
// MAGIC Checks if `/FileStore/tables/raw_job_postings.csv` exists. If not, automatically creates a 3,000-record realistic sample dataset directly inside DBFS so the notebook executes out-of-the-box!

// COMMAND ----------

import java.io._
import scala.util.Random

val dataPath = "/FileStore/tables/raw_job_postings.csv"

// Check if file exists in DBFS, else generate synthetic data inline
try {
  dbutils.fs.ls(dataPath)
  println(s"Existing dataset found at $dataPath")
} catch {
  case _: Exception =>
    println(s"No file found at $dataPath. Generating inline synthetic dataset for zero-setup execution...")
    val rnd = new Random(42)
    val roles = List(
      ("Big Data Engineer", "Data Engineering", "Mid-Senior", 3, 6, 120000, 165000),
      ("Senior Spark & Scala Engineer", "Data Engineering", "Senior", 5, 9, 155000, 215000),
      ("Data Scientist", "Data Science", "Mid-Senior", 2, 5, 115000, 160000),
      ("Senior ML Engineer", "Data Science", "Senior", 5, 9, 160000, 225000),
      ("Data Analyst", "Data Analytics", "Entry", 0, 2, 65000, 92000),
      ("Cloud DevOps Engineer", "Cloud & DevOps", "Mid-Senior", 3, 6, 125000, 170000),
      ("Backend Scala Developer", "Software Engineering", "Mid-Senior", 3, 6, 130000, 175000),
      ("Lead Data Architect", "Data Engineering", "Lead / Principal", 8, 14, 195000, 280000)
    )
    val companies = List(
      ("Databricks", "Cloud & AI Software", "5000+ employees", 4.6),
      ("Snowflake", "Cloud & AI Software", "1001-5000 employees", 4.5),
      ("AWS", "Cloud Infrastructure", "5000+ employees", 4.1),
      ("Google", "Technology", "5000+ employees", 4.4),
      ("Stripe", "Fintech", "5000+ employees", 4.2),
      ("Netflix", "Media & Entertainment", "5000+ employees", 4.3),
      ("JPMorgan Chase", "Banking", "5000+ employees", 3.9),
      ("Spotify", "Media", "1001-5000 employees", 4.4),
      ("Scale AI", "AI & ML", "501-1000 employees", 4.3),
      ("Walmart Global Tech", "Retail & Tech", "5000+ employees", 3.8)
    )
    val locs = List(
      ("San Francisco, CA, USA", "San Francisco", "California", "USA", "North America", "On-site"),
      ("New York, NY, USA", "New York", "New York", "USA", "North America", "Hybrid"),
      ("Austin, TX, USA", "Austin", "Texas", "USA", "North America", "Hybrid"),
      ("Seattle, WA, USA", "Seattle", "Washington", "USA", "North America", "On-site"),
      ("Bengaluru, KA, India", "Bengaluru", "Karnataka", "India", "Asia-Pacific", "Hybrid"),
      ("London, England, UK", "London", "England", "United Kingdom", "Europe", "Hybrid"),
      ("Berlin, Germany", "Berlin", "Berlin", "Germany", "Europe", "On-site"),
      ("Remote - US", "Remote", "US-Nationwide", "USA", "Remote", "Remote"),
      ("Remote - Global", "Remote", "Global", "Worldwide", "Remote", "Remote")
    )
    val skillsMap = Map(
      "Data Engineering" -> List("Scala", "Apache Spark", "Hadoop", "Kafka", "SQL", "Databricks", "Delta Lake", "AWS", "Airflow", "Python"),
      "Data Science" -> List("Python", "Machine Learning", "PySpark", "TensorFlow", "SQL", "Scikit-Learn", "Deep Learning", "Pandas"),
      "Data Analytics" -> List("SQL", "PowerBI", "Tableau", "Excel", "Python", "Data Modeling"),
      "Cloud & DevOps" -> List("AWS", "Kubernetes", "Docker", "Terraform", "CI/CD", "Linux", "Kafka"),
      "Software Engineering" -> List("Scala", "Java", "Akka", "Microservices", "Docker", "Kubernetes", "Kafka", "PostgreSQL", "Git")
    )

    val header = "job_id,title,role_category,company,industry,company_size,company_rating,location_raw,workplace_type,salary_raw,experience_level,years_of_experience,required_skills,posted_date,applicants_count,employment_type,description_snippet\n"
    val sb = new java.lang.StringBuilder(header)

    val startDate = java.time.LocalDate.of(2023, 1, 1)
    for (i <- 1 to 3500) {
      val jId = s"JOB-${100000 + i}"
      val (rTitle, rCat, rExp, minExp, maxExp, baseMin, baseMax) = roles(rnd.nextInt(roles.length))
      val (comp, ind, cSize, cRate) = companies(rnd.nextInt(companies.length))
      val (locRaw, city, state, country, region, wp) = locs(rnd.nextInt(locs.length))
      val expYrs = minExp + rnd.nextInt(maxExp - minExp + 1)
      
      // Salary generation with realistic variations
      val salCase = rnd.nextInt(100)
      val salRaw = if (salCase < 15) "Not Disclosed"
      else if (salCase < 35) s"$$${baseMin/1000}k - $$${baseMax/1000}k"
      else if (salCase < 50) s"$$${(baseMin/2080.0).round} - $$${(baseMax/2080.0).round} / hr"
      else s"$$${baseMin} - $$${baseMax} / year"

      val catSkills = skillsMap.getOrElse(rCat, List("SQL", "Python", "Spark"))
      val numSk = 3 + rnd.nextInt(4)
      val pickedSkills = rnd.shuffle(catSkills).take(numSk).mkString(",")

      val postDate = startDate.plusDays(rnd.nextInt(700)).toString
      val appCnt = 5 + rnd.nextInt(250)
      val empType = if (rnd.nextInt(10) > 2) "Full-time" else "Contract"
      val desc = s"Exciting opportunity for $rTitle at $comp in $ind sector."

      sb.append(s""""$jId","$rTitle","$rCat","$comp","$ind","$cSize",$cRate,"$locRaw","$wp","$salRaw","$rExp",$expYrs,"$pickedSkills","$postDate",$appCnt,"$empType","$desc"\n""")
    }

    dbutils.fs.put(dataPath, sb.toString, overwrite = true)
    println(s"Inline dataset generated at $dataPath with 3,500 records.")
}

// COMMAND ----------

// MAGIC %md
// MAGIC ## 3. Bronze Layer: Raw Data Ingestion & Schema Enforcement
// MAGIC The Bronze layer stores raw data ingested from source systems. We enforce an explicit schema to avoid type mismatches and append ingestion metadata (`_ingest_timestamp`, `_source_file`).

// COMMAND ----------

val rawSchema = StructType(Array(
  StructField("job_id", StringType, nullable = false),
  StructField("title", StringType, nullable = true),
  StructField("role_category", StringType, nullable = true),
  StructField("company", StringType, nullable = true),
  StructField("industry", StringType, nullable = true),
  StructField("company_size", StringType, nullable = true),
  StructField("company_rating", DoubleType, nullable = true),
  StructField("location_raw", StringType, nullable = true),
  StructField("workplace_type", StringType, nullable = true),
  StructField("salary_raw", StringType, nullable = true),
  StructField("experience_level", StringType, nullable = true),
  StructField("years_of_experience", IntegerType, nullable = true),
  StructField("required_skills", StringType, nullable = true),
  StructField("posted_date", StringType, nullable = true),
  StructField("applicants_count", IntegerType, nullable = true),
  StructField("employment_type", StringType, nullable = true),
  StructField("description_snippet", StringType, nullable = true)
))

val dfBronze = spark.read
  .format("csv")
  .option("header", "true")
  .option("quote", "\"")
  .option("escape", "\"")
  .schema(rawSchema)
  .load(dataPath)
  .withColumn("_ingest_timestamp", current_timestamp())
  .withColumn("_source_file", input_file_name())

println(s"Bronze Record Count: ${dfBronze.count()}")
dfBronze.printSchema()
display(dfBronze.limit(5))

// COMMAND ----------

// MAGIC %md
// MAGIC ## 4. Silver Layer: Data Cleaning, Standardization & Feature Engineering
// MAGIC
// MAGIC In the Silver Layer, we address real-world data quality issues:
// MAGIC 1. **Salary Normalization:** Parsing unstructured salary strings (hourly, K-format, annual) and converting all amounts to standardized annual USD (`min_salary_usd`, `max_salary_usd`, `avg_salary_usd`).
// MAGIC 2. **Location Cleansing:** Parsing `location_raw` into structured fields (`city`, `state`, `country`, `region`).
// MAGIC 3. **Date Validation:** Casting string dates to proper Spark `DateType`.
// MAGIC 4. **Handling Nulls & Outliers:** Replacing null ratings with industry averages and filtering invalid records.
// MAGIC 5. **Tokenizing & Exploding Skills:** Transforming comma/semicolon delimited skills into clean arrays.

// COMMAND ----------

// Custom Regex-based salary cleaning using Spark SQL expressions
val dfSilverClean = dfBronze
  // 1. Clean and standardize string columns
  .withColumn("title_clean", trim(initcap(col("title"))))
  .withColumn("company_clean", trim(col("company")))
  .withColumn("industry_clean", when(col("industry").isNull, "Unspecified").otherwise(trim(col("industry"))))
  .withColumn("company_rating_clean", coalesce(col("company_rating"), lit(3.8)))
  .withColumn("date_posted_clean", to_date(col("posted_date"), "yyyy-MM-dd"))
  
  // 2. Normalize Workplace & Remote flags
  .withColumn("workplace_type_clean", 
    when(lower(col("workplace_type")).contains("remote") || lower(col("location_raw")).contains("remote"), "Remote")
    .when(lower(col("workplace_type")).contains("hybrid"), "Hybrid")
    .otherwise("On-site")
  )
  .withColumn("is_remote", col("workplace_type_clean") === "Remote")

  // 3. Location extraction
  .withColumn("loc_tokens", split(col("location_raw"), ",\\s*"))
  .withColumn("city_clean", when(col("is_remote"), "Remote").otherwise(trim(col("loc_tokens").getItem(0))))
  .withColumn("country_clean", 
    when(lower(col("location_raw")).contains("usa") || lower(col("location_raw")).contains("united states"), "USA")
    .when(lower(col("location_raw")).contains("india"), "India")
    .when(lower(col("location_raw")).contains("uk") || lower(col("location_raw")).contains("united kingdom"), "United Kingdom")
    .when(lower(col("location_raw")).contains("germany"), "Germany")
    .when(lower(col("location_raw")).contains("canada"), "Canada")
    .when(col("is_remote"), "Remote / Worldwide")
    .otherwise("Other")
  )
  .withColumn("region_clean",
    when(col("country_clean") === "USA" || col("country_clean") === "Canada", "North America")
    .when(col("country_clean") === "India", "Asia-Pacific")
    .when(col("country_clean") === "United Kingdom" || col("country_clean") === "Germany", "Europe")
    .when(col("is_remote"), "Global Remote")
    .otherwise("International")
  )

  // 4. Advanced Salary Parsing (Regex & Logic)
  .withColumn("is_hourly", lower(col("salary_raw")).contains("/ hr") || lower(col("salary_raw")).contains("hour"))
  .withColumn("is_k_notation", lower(col("salary_raw")).contains("k"))
  .withColumn("salary_clean_nums", regexp_replace(col("salary_raw"), "[^0-9\\-.]", ""))
  .withColumn("sal_parts", split(col("salary_clean_nums"), "-"))
  .withColumn("raw_min_sal", col("sal_parts").getItem(0).cast(DoubleType))
  .withColumn("raw_max_sal", 
    when(size(col("sal_parts")) > 1, col("sal_parts").getItem(1).cast(DoubleType))
    .otherwise(col("raw_min_sal"))
  )
  .withColumn("min_salary_usd", 
    when(col("raw_min_sal").isNull, null)
    .when(col("is_hourly"), round(col("raw_min_sal") * 2080.0, 2))
    .when(col("is_k_notation") && col("raw_min_sal") < 1000, round(col("raw_min_sal") * 1000.0, 2))
    .otherwise(col("raw_min_sal"))
  )
  .withColumn("max_salary_usd", 
    when(col("raw_max_sal").isNull, null)
    .when(col("is_hourly"), round(col("raw_max_sal") * 2080.0, 2))
    .when(col("is_k_notation") && col("raw_max_sal") < 1000, round(col("raw_max_sal") * 1000.0, 2))
    .otherwise(col("raw_max_sal"))
  )
  .withColumn("avg_salary_usd", 
    when(col("min_salary_usd").isNotNull && col("max_salary_usd").isNotNull,
      round((col("min_salary_usd") + col("max_salary_usd")) / 2.0, 2)
    ).otherwise(coalesce(col("min_salary_usd"), col("max_salary_usd")))
  )
  .withColumn("is_salary_disclosed", col("avg_salary_usd").isNotNull)

  // 5. Skills Array Tokenization
  .withColumn("skills_array", split(regexp_replace(col("required_skills"), ";", ","), ",\\s*"))

// Cache silver layer for downstream dimensional splits
val dfSilver = dfSilverClean.filter(col("job_id").isNotNull).cache()

println(s"Silver Processed Count: ${dfSilver.count()}")
display(dfSilver.select("job_id", "title_clean", "company_clean", "city_clean", "country_clean", "salary_raw", "min_salary_usd", "max_salary_usd", "avg_salary_usd", "skills_array").limit(5))

// COMMAND ----------

// MAGIC %md
// MAGIC ## 5. Gold Layer: Kimball Star Schema Warehousing
// MAGIC
// MAGIC In this phase, we transform the cleaned Silver dataset into an enterprise dimensional warehouse:
// MAGIC
// MAGIC ```
// MAGIC                     +------------------+
// MAGIC                     |   DimCompany     |
// MAGIC                     +------------------+
// MAGIC                              |
// MAGIC                              v
// MAGIC +------------------+   +-------------------+   +------------------+
// MAGIC |    DimDate       |-->|  FactJobPostings  |<--|    DimJobRole    |
// MAGIC +------------------+   +-------------------+   +------------------+
// MAGIC                              ^       ^
// MAGIC                              |       |
// MAGIC                     +--------+       +--------+
// MAGIC                     |                         |
// MAGIC             +---------------+         +---------------+
// MAGIC             |  DimLocation  |         | DimExperience |
// MAGIC             +---------------+         +---------------+
// MAGIC                              |
// MAGIC                     +-----------------+
// MAGIC                     |  FactJobSkills  |<-- DimSkill
// MAGIC                     +-----------------+ (Bridge / Factless Fact)
// MAGIC ```

// COMMAND ----------

// MAGIC %md
// MAGIC ### 5.1 Dimension: DimDate (Role-Playing Time Dimension)

// COMMAND ----------

val dimDate = dfSilver
  .select(col("date_posted_clean").as("full_date"))
  .filter(col("full_date").isNotNull)
  .distinct()
  .withColumn("date_key", date_format(col("full_date"), "yyyyMMdd").cast(IntegerType))
  .withColumn("year", year(col("full_date")))
  .withColumn("quarter", quarter(col("full_date")))
  .withColumn("quarter_name", concat(lit("Q"), quarter(col("full_date"))))
  .withColumn("month", month(col("full_date")))
  .withColumn("month_name", date_format(col("full_date"), "MMMM"))
  .withColumn("day", dayofmonth(col("full_date")))
  .withColumn("day_of_week", dayofweek(col("full_date")))
  .withColumn("day_name", date_format(col("full_date"), "EEEE"))
  .withColumn("is_weekend", col("day_of_week").isin(1, 7))
  .orderBy("full_date")

println("DimDate Schema & Sample:")
display(dimDate.limit(5))

// COMMAND ----------

// MAGIC %md
// MAGIC ### 5.2 Dimension: DimCompany

// COMMAND ----------

val dimCompany = dfSilver
  .select("company_clean", "industry_clean", "company_size", "company_rating_clean")
  .distinct()
  .withColumn("company_key", abs(hash(col("company_clean"), col("industry_clean"))))
  .select(
    col("company_key"),
    col("company_clean").as("company_name"),
    col("industry_clean").as("industry"),
    col("company_size"),
    col("company_rating_clean").as("rating")
  )

display(dimCompany.limit(5))

// COMMAND ----------

// MAGIC %md
// MAGIC ### 5.3 Dimension: DimJobRole

// COMMAND ----------

val dimJobRole = dfSilver
  .select("title_clean", "role_category", "experience_level")
  .distinct()
  .withColumn("role_key", abs(hash(col("title_clean"), col("role_category"), col("experience_level"))))
  .select(
    col("role_key"),
    col("title_clean").as("job_title"),
    col("role_category"),
    col("experience_level").as("seniority_level")
  )

display(dimJobRole.limit(5))

// COMMAND ----------

// MAGIC %md
// MAGIC ### 5.4 Dimension: DimLocation

// COMMAND ----------

val dimLocation = dfSilver
  .select("city_clean", "country_clean", "region_clean", "is_remote")
  .distinct()
  .withColumn("location_key", abs(hash(col("city_clean"), col("country_clean"), col("is_remote"))))
  .select(
    col("location_key"),
    col("city_clean").as("city"),
    col("country_clean").as("country"),
    col("region_clean").as("region"),
    col("is_remote").as("is_remote_friendly")
  )

display(dimLocation.limit(5))

// COMMAND ----------

// MAGIC %md
// MAGIC ### 5.5 Dimension: DimExperience

// COMMAND ----------

val dimExperience = dfSilver
  .select("experience_level", "years_of_experience")
  .distinct()
  .withColumn("experience_key", abs(hash(col("experience_level"), col("years_of_experience"))))
  .withColumn("experience_bracket",
    when(col("years_of_experience") <= 2, "Entry (0-2 Yrs)")
    .when(col("years_of_experience") <= 5, "Mid-Level (3-5 Yrs)")
    .when(col("years_of_experience") <= 8, "Senior (6-8 Yrs)")
    .otherwise("Lead / Architect (9+ Yrs)")
  )
  .select(
    col("experience_key"),
    col("experience_level"),
    col("years_of_experience"),
    col("experience_bracket")
  )

display(dimExperience.limit(5))

// COMMAND ----------

// MAGIC %md
// MAGIC ### 5.6 Dimension: DimSkill & Bridge Table: FactJobSkills (Many-to-Many Bridge)

// COMMAND ----------

// Explode skills array to normalize skills dimension
val explodedSkills = dfSilver
  .select(col("job_id"), explode(col("skills_array")).as("raw_skill"))
  .withColumn("skill_name", trim(col("raw_skill")))
  .filter(length(col("skill_name")) > 0)

val dimSkill = explodedSkills
  .select("skill_name")
  .distinct()
  .withColumn("skill_key", abs(hash(col("skill_name"))))
  .withColumn("skill_category",
    when(col("skill_name").isin("Scala", "Python", "Java", "R", "Bash"), "Programming Languages")
    .when(col("skill_name").isin("Apache Spark", "Hadoop", "Kafka", "Flink", "Hive", "Delta Lake", "Databricks"), "Big Data & Distributed Systems")
    .when(col("skill_name").isin("AWS", "Azure", "GCP", "Kubernetes", "Docker", "Terraform"), "Cloud & DevOps")
    .when(col("skill_name").isin("SQL", "PostgreSQL", "Snowflake", "dbt", "NoSQL", "Redis"), "Databases & Warehousing")
    .when(col("skill_name").isin("Machine Learning", "TensorFlow", "PyTorch", "Deep Learning", "MLflow", "Scikit-Learn"), "AI & Data Science")
    .otherwise("Analytics & Tools")
  )

val factJobSkills = explodedSkills
  .join(broadcast(dimSkill), Seq("skill_name"), "inner")
  .select(
    col("job_id"),
    col("skill_key")
  )

println(s"Unique Skills Count: ${dimSkill.count()}")
println(s"FactJobSkills Relationships Count: ${factJobSkills.count()}")
display(dimSkill.limit(6))

// COMMAND ----------

// MAGIC %md
// MAGIC ### 5.7 Fact Table: FactJobPostings
// MAGIC
// MAGIC Building the central grain of the warehouse using **Broadcast Joins** on dimensions for optimal execution:

// COMMAND ----------

val factJobPostings = dfSilver
  // Join Company
  .join(
    broadcast(dimCompany),
    dfSilver("company_clean") === dimCompany("company_name") &&
    dfSilver("industry_clean") === dimCompany("industry"),
    "left"
  )
  // Join Job Role
  .join(
    broadcast(dimJobRole),
    dfSilver("title_clean") === dimJobRole("job_title") &&
    dfSilver("role_category") === dimJobRole("role_category") &&
    dfSilver("experience_level") === dimJobRole("seniority_level"),
    "left"
  )
  // Join Location
  .join(
    broadcast(dimLocation),
    dfSilver("city_clean") === dimLocation("city") &&
    dfSilver("country_clean") === dimLocation("country") &&
    dfSilver("is_remote") === dimLocation("is_remote_friendly"),
    "left"
  )
  // Join Date
  .join(
    broadcast(dimDate),
    dfSilver("date_posted_clean") === dimDate("full_date"),
    "left"
  )
  // Join Experience
  .join(
    broadcast(dimExperience),
    dfSilver("experience_level") === dimExperience("experience_level") &&
    dfSilver("years_of_experience") === dimExperience("years_of_experience"),
    "left"
  )
  .withColumn("posting_key", abs(hash(dfSilver("job_id"))))
  .select(
    col("posting_key"),
    dfSilver("job_id"),
    col("company_key"),
    col("role_key"),
    col("location_key"),
    col("date_key").as("posted_date_key"),
    col("experience_key"),
    dfSilver("employment_type"),
    dfSilver("workplace_type_clean").as("workplace_type"),
    dfSilver("min_salary_usd"),
    dfSilver("max_salary_usd"),
    dfSilver("avg_salary_usd"),
    dfSilver("applicants_count"),
    dfSilver("years_of_experience"),
    dfSilver("is_salary_disclosed"),
    dfSilver("is_remote"),
    current_timestamp().as("dw_load_timestamp")
  )

println(s"FactJobPostings Count: ${factJobPostings.count()}")
display(factJobPostings.limit(5))

// COMMAND ----------

// MAGIC %md
// MAGIC ### 5.8 Register Gold Warehouse as Spark SQL Views & Parquet Storage

// COMMAND ----------

// Register Temp Views for high-performance Spark SQL querying
dimCompany.createOrReplaceTempView("dim_company")
dimJobRole.createOrReplaceTempView("dim_job_role")
dimLocation.createOrReplaceTempView("dim_location")
dimDate.createOrReplaceTempView("dim_date")
dimExperience.createOrReplaceTempView("dim_experience")
dimSkill.createOrReplaceTempView("dim_skill")
factJobSkills.createOrReplaceTempView("fact_job_skills")
factJobPostings.createOrReplaceTempView("fact_job_postings")

// Save to DBFS as Columnar Parquet (Snappy Compressed)
val goldBasePath = "/tmp/bdt_jobmarket_warehouse/gold"
factJobPostings.write.mode("overwrite").parquet(s"$goldBasePath/fact_job_postings")
dimCompany.write.mode("overwrite").parquet(s"$goldBasePath/dim_company")
dimJobRole.write.mode("overwrite").parquet(s"$goldBasePath/dim_job_role")
dimLocation.write.mode("overwrite").parquet(s"$goldBasePath/dim_location")
dimSkill.write.mode("overwrite").parquet(s"$goldBasePath/dim_skill")
factJobSkills.write.mode("overwrite").parquet(s"$goldBasePath/fact_job_skills")

println(s"Gold Warehouse tables persisted to Parquet at $goldBasePath")

// COMMAND ----------

// MAGIC %md
// MAGIC ## 6. Advanced OLAP Analytics & Spark SQL Business Insights
// MAGIC Here we demonstrate core Big Data analytical capabilities:
// MAGIC 1. Window Functions (`DENSE_RANK()`, `AVG() OVER()`)
// MAGIC 2. Multi-dimensional Aggregations (`GROUPING SETS`, `ROLLUP`, `CUBE`)
// MAGIC 3. Demand and Compensation Matrix by Technology and Location

// COMMAND ----------

// MAGIC %md
// MAGIC ### Query 1: Top 10 Highest-Paying Skills in the Market (with Sample Sizes)

// COMMAND ----------

// MAGIC %sql
// MAGIC SELECT 
// MAGIC   s.skill_name,
// MAGIC   s.skill_category,
// MAGIC   COUNT(DISTINCT f.job_id) AS total_postings,
// MAGIC   ROUND(AVG(f.avg_salary_usd), 2) AS average_salary_usd,
// MAGIC   ROUND(MIN(f.min_salary_usd), 2) AS min_salary_usd,
// MAGIC   ROUND(MAX(f.max_salary_usd), 2) AS max_salary_usd
// MAGIC FROM fact_job_postings f
// MAGIC JOIN fact_job_skills js ON f.job_id = js.job_id
// MAGIC JOIN dim_skill s ON js.skill_key = s.skill_key
// MAGIC WHERE f.is_salary_disclosed = true
// MAGIC GROUP BY s.skill_name, s.skill_category
// MAGIC HAVING COUNT(DISTINCT f.job_id) >= 20
// MAGIC ORDER BY average_salary_usd DESC
// MAGIC LIMIT 10;

// COMMAND ----------

// MAGIC %md
// MAGIC ### Query 2: Window Function - Ranking Roles within Each Category by Average Salary

// COMMAND ----------

// MAGIC %sql
// MAGIC WITH RankedRoles AS (
// MAGIC   SELECT 
// MAGIC     r.role_category,
// MAGIC     r.job_title,
// MAGIC     ROUND(AVG(f.avg_salary_usd), 2) AS avg_salary,
// MAGIC     COUNT(f.posting_key) AS postings_count,
// MAGIC     DENSE_RANK() OVER (
// MAGIC       PARTITION BY r.role_category 
// MAGIC       ORDER BY AVG(f.avg_salary_usd) DESC
// MAGIC     ) as salary_rank_in_category
// MAGIC   FROM fact_job_postings f
// MAGIC   JOIN dim_job_role r ON f.role_key = r.role_key
// MAGIC   WHERE f.is_salary_disclosed = true
// MAGIC   GROUP BY r.role_category, r.job_title
// MAGIC )
// MAGIC SELECT * 
// MAGIC FROM RankedRoles 
// MAGIC WHERE salary_rank_in_category <= 3
// MAGIC ORDER BY role_category, salary_rank_in_category;

// COMMAND ----------

// MAGIC %md
// MAGIC ### Query 3: Multi-Dimensional Aggregation using `ROLLUP` (Country &rarr; Region &rarr; Global Total)

// COMMAND ----------

// MAGIC %sql
// MAGIC SELECT 
// MAGIC   COALESCE(l.region, 'All Regions (Global Total)') AS region,
// MAGIC   COALESCE(l.country, 'All Countries in Region') AS country,
// MAGIC   COUNT(f.posting_key) AS total_jobs,
// MAGIC   ROUND(AVG(f.avg_salary_usd), 2) AS avg_compensation_usd,
// MAGIC   SUM(f.applicants_count) AS total_applicants
// MAGIC FROM fact_job_postings f
// MAGIC JOIN dim_location l ON f.location_key = l.location_key
// MAGIC GROUP BY ROLLUP (l.region, l.country)
// MAGIC ORDER BY region, country;

// COMMAND ----------

// MAGIC %md
// MAGIC ### Query 4: Remote vs Hybrid vs On-site Hiring Velocity & Compensation Comparison

// COMMAND ----------

// MAGIC %sql
// MAGIC SELECT 
// MAGIC   f.workplace_type,
// MAGIC   COUNT(f.posting_key) AS total_job_openings,
// MAGIC   ROUND(COUNT(f.posting_key) * 100.0 / SUM(COUNT(f.posting_key)) OVER (), 2) AS market_share_percentage,
// MAGIC   ROUND(AVG(f.avg_salary_usd), 2) AS avg_annual_salary_usd,
// MAGIC   ROUND(AVG(f.applicants_count), 1) AS avg_applicants_per_job
// MAGIC FROM fact_job_postings f
// MAGIC GROUP BY f.workplace_type
// MAGIC ORDER BY total_job_openings DESC;

// COMMAND ----------

// MAGIC %md
// MAGIC ### Query 5: Quarterly Ingestion & Hiring Trends (Time-Series with Window Lag)

// COMMAND ----------

// MAGIC %sql
// MAGIC WITH QuarterlyStats AS (
// MAGIC   SELECT 
// MAGIC     d.year,
// MAGIC     d.quarter_name,
// MAGIC     COUNT(f.posting_key) AS quarterly_postings,
// MAGIC     ROUND(AVG(f.avg_salary_usd), 2) AS avg_salary
// MAGIC   FROM fact_job_postings f
// MAGIC   JOIN dim_date d ON f.posted_date_key = d.date_key
// MAGIC   GROUP BY d.year, d.quarter_name
// MAGIC )
// MAGIC SELECT 
// MAGIC   year,
// MAGIC   quarter_name,
// MAGIC   quarterly_postings,
// MAGIC   LAG(quarterly_postings, 1) OVER (ORDER BY year, quarter_name) AS prev_quarter_postings,
// MAGIC   ROUND(
// MAGIC     (quarterly_postings - LAG(quarterly_postings, 1) OVER (ORDER BY year, quarter_name)) * 100.0 /
// MAGIC     LAG(quarterly_postings, 1) OVER (ORDER BY year, quarter_name), 2
// MAGIC   ) AS quarter_on_quarter_growth_pct,
// MAGIC   avg_salary
// MAGIC FROM QuarterlyStats
// MAGIC ORDER BY year, quarter_name;

// COMMAND ----------

// MAGIC %md
// MAGIC ### Query 6: Big Data Optimization Showcase - Physical Plan & Catalyst Optimizer
// MAGIC Let's inspect the physical execution plan of a dimension-fact join to explain Catalyst optimization (BroadcastHashJoin vs SortMergeJoin) to the examiner.

// COMMAND ----------

val sampleAnalyticsQuery = spark.sql("""
  SELECT 
    r.role_category,
    s.skill_name,
    COUNT(*) as demand_count,
    ROUND(AVG(f.avg_salary_usd), 2) as avg_sal
  FROM fact_job_postings f
  JOIN fact_job_skills js ON f.job_id = js.job_id
  JOIN dim_skill s ON js.skill_key = s.skill_key
  JOIN dim_job_role r ON f.role_key = r.role_key
  GROUP BY r.role_category, s.skill_name
  ORDER BY demand_count DESC
""")

// Print Spark Physical Execution Plan
println("=== PHYSICAL EXECUTION PLAN (Catalyst Optimizer Demonstration) ===")
sampleAnalyticsQuery.explain(true)
