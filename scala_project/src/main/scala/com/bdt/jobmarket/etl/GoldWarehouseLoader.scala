package com.bdt.jobmarket.etl

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.IntegerType

object GoldWarehouseLoader {

  case class WarehouseTables(
    dimCompany: DataFrame,
    dimJobRole: DataFrame,
    dimLocation: DataFrame,
    dimDate: DataFrame,
    dimExperience: DataFrame,
    dimSkill: DataFrame,
    factJobSkills: DataFrame,
    factJobPostings: DataFrame
  )

  def buildStarSchema(dfSilver: DataFrame): WarehouseTables = {

    // 1. DimDate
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

    // 2. DimCompany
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

    // 3. DimJobRole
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

    // 4. DimLocation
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

    // 5. DimExperience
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

    // 6. DimSkill & FactJobSkills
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
      .select(col("job_id"), col("skill_key"))

    // 7. FactJobPostings
    val factJobPostings = dfSilver
      .join(
        broadcast(dimCompany),
        dfSilver("company_clean") === dimCompany("company_name") &&
        dfSilver("industry_clean") === dimCompany("industry"),
        "left"
      )
      .join(
        broadcast(dimJobRole),
        dfSilver("title_clean") === dimJobRole("job_title") &&
        dfSilver("role_category") === dimJobRole("role_category") &&
        dfSilver("experience_level") === dimJobRole("seniority_level"),
        "left"
      )
      .join(
        broadcast(dimLocation),
        dfSilver("city_clean") === dimLocation("city") &&
        dfSilver("country_clean") === dimLocation("country") &&
        dfSilver("is_remote") === dimLocation("is_remote_friendly"),
        "left"
      )
      .join(
        broadcast(dimDate),
        dfSilver("date_posted_clean") === dimDate("full_date"),
        "left"
      )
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

    WarehouseTables(
      dimCompany,
      dimJobRole,
      dimLocation,
      dimDate,
      dimExperience,
      dimSkill,
      factJobSkills,
      factJobPostings
    )
  }

  def saveWarehouse(tables: WarehouseTables, basePath: String): Unit = {
    tables.factJobPostings.write.mode("overwrite").parquet(s"$basePath/fact_job_postings")
    tables.dimCompany.write.mode("overwrite").parquet(s"$basePath/dim_company")
    tables.dimJobRole.write.mode("overwrite").parquet(s"$basePath/dim_job_role")
    tables.dimLocation.write.mode("overwrite").parquet(s"$basePath/dim_location")
    tables.dimDate.write.mode("overwrite").parquet(s"$basePath/dim_date")
    tables.dimExperience.write.mode("overwrite").parquet(s"$basePath/dim_experience")
    tables.dimSkill.write.mode("overwrite").parquet(s"$basePath/dim_skill")
    tables.factJobSkills.write.mode("overwrite").parquet(s"$basePath/fact_job_skills")
  }
}
