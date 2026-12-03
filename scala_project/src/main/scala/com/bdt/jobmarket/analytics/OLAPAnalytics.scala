package com.bdt.jobmarket.analytics

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object OLAPAnalytics {

  /**
   * Registers all star schema tables as temporary views for Spark SQL execution.
   */
  def registerViews(spark: SparkSession, goldBasePath: String): Unit = {
    spark.read.parquet(s"$goldBasePath/fact_job_postings").createOrReplaceTempView("fact_job_postings")
    spark.read.parquet(s"$goldBasePath/dim_company").createOrReplaceTempView("dim_company")
    spark.read.parquet(s"$goldBasePath/dim_job_role").createOrReplaceTempView("dim_job_role")
    spark.read.parquet(s"$goldBasePath/dim_location").createOrReplaceTempView("dim_location")
    spark.read.parquet(s"$goldBasePath/dim_date").createOrReplaceTempView("dim_date")
    spark.read.parquet(s"$goldBasePath/dim_experience").createOrReplaceTempView("dim_experience")
    spark.read.parquet(s"$goldBasePath/dim_skill").createOrReplaceTempView("dim_skill")
    spark.read.parquet(s"$goldBasePath/fact_job_skills").createOrReplaceTempView("fact_job_skills")
  }

  /**
   * Analysis 1: Top in-demand and highest paying skills in Big Data & Cloud.
   */
  def topPayingSkills(spark: SparkSession): DataFrame = {
    spark.sql("""
      SELECT 
        s.skill_name,
        s.skill_category,
        COUNT(DISTINCT f.job_id) AS total_postings,
        ROUND(AVG(f.avg_salary_usd), 2) AS average_salary_usd,
        ROUND(MIN(f.min_salary_usd), 2) AS min_salary_usd,
        ROUND(MAX(f.max_salary_usd), 2) AS max_salary_usd
      FROM fact_job_postings f
      JOIN fact_job_skills js ON f.job_id = js.job_id
      JOIN dim_skill s ON js.skill_key = s.skill_key
      WHERE f.is_salary_disclosed = true
      GROUP BY s.skill_name, s.skill_category
      HAVING COUNT(DISTINCT f.job_id) >= 15
      ORDER BY average_salary_usd DESC
      LIMIT 10
    """)
  }

  /**
   * Analysis 2: Window Function - Ranking job roles within categories by salary.
   */
  def rankRolesByCategory(spark: SparkSession): DataFrame = {
    spark.sql("""
      WITH CategorySalary AS (
        SELECT 
          r.role_category,
          r.job_title,
          ROUND(AVG(f.avg_salary_usd), 2) AS avg_salary,
          COUNT(f.posting_key) AS postings_count,
          DENSE_RANK() OVER (
            PARTITION BY r.role_category 
            ORDER BY AVG(f.avg_salary_usd) DESC
          ) AS rank_in_category
        FROM fact_job_postings f
        JOIN dim_job_role r ON f.role_key = r.role_key
        WHERE f.is_salary_disclosed = true
        GROUP BY r.role_category, r.job_title
      )
      SELECT * FROM CategorySalary WHERE rank_in_category <= 3
      ORDER BY role_category, rank_in_category
    """)
  }

  /**
   * Analysis 3: Multi-dimensional Aggregation with ROLLUP.
   */
  def regionalRollup(spark: SparkSession): DataFrame = {
    spark.sql("""
      SELECT 
        COALESCE(l.region, 'Global Total') AS region,
        COALESCE(l.country, 'All Countries') AS country,
        COUNT(f.posting_key) AS total_jobs,
        ROUND(AVG(f.avg_salary_usd), 2) AS avg_compensation_usd,
        SUM(f.applicants_count) AS total_applicants
      FROM fact_job_postings f
      JOIN dim_location l ON f.location_key = l.location_key
      GROUP BY ROLLUP (l.region, l.country)
      ORDER BY region, country
    """)
  }

  /**
   * Analysis 4: Remote vs Hybrid vs On-Site Market Dynamics.
   */
  def remoteWorkAnalysis(spark: SparkSession): DataFrame = {
    spark.sql("""
      SELECT 
        f.workplace_type,
        COUNT(f.posting_key) AS total_jobs,
        ROUND(COUNT(f.posting_key) * 100.0 / SUM(COUNT(f.posting_key)) OVER (), 2) AS market_pct,
        ROUND(AVG(f.avg_salary_usd), 2) AS avg_annual_salary,
        ROUND(AVG(f.applicants_count), 1) AS avg_applicants
      FROM fact_job_postings f
      GROUP BY f.workplace_type
      ORDER BY total_jobs DESC
    """)
  }

  /**
   * Analysis 5: Time-series Quarterly Hiring Trends with Window LAG function.
   */
  def quarterlyGrowthTrends(spark: SparkSession): DataFrame = {
    spark.sql("""
      WITH QuarterlyTotals AS (
        SELECT 
          d.year,
          d.quarter_name,
          COUNT(f.posting_key) AS current_qtr_jobs,
          ROUND(AVG(f.avg_salary_usd), 2) AS avg_salary
        FROM fact_job_postings f
        JOIN dim_date d ON f.posted_date_key = d.date_key
        GROUP BY d.year, d.quarter_name
      )
      SELECT 
        year,
        quarter_name,
        current_qtr_jobs,
        LAG(current_qtr_jobs, 1) OVER (ORDER BY year, quarter_name) AS prev_qtr_jobs,
        ROUND(
          (current_qtr_jobs - LAG(current_qtr_jobs, 1) OVER (ORDER BY year, quarter_name)) * 100.0 /
          LAG(current_qtr_jobs, 1) OVER (ORDER BY year, quarter_name), 2
        ) AS qtr_growth_pct,
        avg_salary
      FROM QuarterlyTotals
      ORDER BY year, quarter_name
    """)
  }
}
