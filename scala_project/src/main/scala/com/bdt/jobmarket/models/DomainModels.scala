package com.bdt.jobmarket.models

import org.apache.spark.sql.types._
import java.sql.Date
import java.sql.Timestamp

object DomainModels {

  /**
   * Explicit Schema for Bronze Layer CSV Ingestion.
   */
  val RawJobPostingSchema: StructType = StructType(Array(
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

  // Gold Layer Dimension Case Classes
  case class DimCompany(
    company_key: Long,
    company_name: String,
    industry: String,
    company_size: String,
    rating: Double
  )

  case class DimJobRole(
    role_key: Long,
    job_title: String,
    role_category: String,
    seniority_level: String
  )

  case class DimLocation(
    location_key: Long,
    city: String,
    country: String,
    region: String,
    is_remote_friendly: Boolean
  )

  case class DimDate(
    date_key: Int,
    full_date: Date,
    year: Int,
    quarter: Int,
    quarter_name: String,
    month: Int,
    month_name: String,
    day: Int,
    day_of_week: Int,
    day_name: String,
    is_weekend: Boolean
  )

  case class DimSkill(
    skill_key: Long,
    skill_name: String,
    skill_category: String
  )

  case class FactJobPosting(
    posting_key: Long,
    job_id: String,
    company_key: Long,
    role_key: Long,
    location_key: Long,
    posted_date_key: Int,
    experience_key: Long,
    employment_type: String,
    workplace_type: String,
    min_salary_usd: Option[Double],
    max_salary_usd: Option[Double],
    avg_salary_usd: Option[Double],
    applicants_count: Int,
    years_of_experience: Int,
    is_salary_disclosed: Boolean,
    is_remote: Boolean,
    dw_load_timestamp: Timestamp
  )
}
