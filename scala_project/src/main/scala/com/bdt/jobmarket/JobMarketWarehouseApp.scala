package com.bdt.jobmarket

import com.bdt.jobmarket.config.SparkSessionBuilder
import com.bdt.jobmarket.etl.{BronzeIngestion, SilverTransformation, GoldWarehouseLoader}
import com.bdt.jobmarket.analytics.OLAPAnalytics

object JobMarketWarehouseApp {

  def main(args: Array[String]): Unit = {
    println("=====================================================================")
    println(" BIG DATA & TECHNIQUES: JOB MARKET DATA WAREHOUSE (SCALA & SPARK)   ")
    println("=====================================================================")

    val rawPath = if (args.length > 0) args(0) else "data/raw_job_postings.csv"
    val goldPath = if (args.length > 1) args(1) else "warehouse/gold"
    val master = if (args.length > 2) Some(args(2)) else Some("local[*]")

    val spark = SparkSessionBuilder.buildSession("JobMarketDataWarehouse", master)
    spark.sparkContext.setLogLevel("WARN")

    try {
      // 1. Bronze Layer Ingestion
      println(s"\n[STEP 1] Ingesting Bronze Layer from $rawPath ...")
      val dfBronze = BronzeIngestion.ingestRawData(spark, rawPath, "csv")
      val rawCount = dfBronze.count()
      println(s"-> Bronze Records Ingested: $rawCount")

      // 2. Silver Layer Cleansing & Standardization
      println("\n[STEP 2] Transforming & Cleansing Data in Silver Layer ...")
      val dfSilver = SilverTransformation.cleanAndStandardize(dfBronze).cache()
      val silverCount = dfSilver.count()
      println(s"-> Silver Validated Records: $silverCount")

      // 3. Gold Layer Star Schema Construction
      println("\n[STEP 3] Constructing Gold Dimensional Warehouse (Star Schema) ...")
      val warehouse = GoldWarehouseLoader.buildStarSchema(dfSilver)
      
      println(s"-> DimCompany Count:       ${warehouse.dimCompany.count()}")
      println(s"-> DimJobRole Count:       ${warehouse.dimJobRole.count()}")
      println(s"-> DimLocation Count:      ${warehouse.dimLocation.count()}")
      println(s"-> DimDate Count:          ${warehouse.dimDate.count()}")
      println(s"-> DimExperience Count:    ${warehouse.dimExperience.count()}")
      println(s"-> DimSkill Count:         ${warehouse.dimSkill.count()}")
      println(s"-> FactJobSkills Count:    ${warehouse.factJobSkills.count()}")
      println(s"-> FactJobPostings Count:  ${warehouse.factJobPostings.count()}")

      // Save to Parquet
      println(s"\n[STEP 4] Persisting Gold Warehouse to Parquet at $goldPath ...")
      GoldWarehouseLoader.saveWarehouse(warehouse, goldPath)
      println("-> Gold Parquet Persistence Complete.")

      // 4. OLAP Analytics & SQL Execution
      println("\n[STEP 5] Running Business Analytics & OLAP Queries ...")
      OLAPAnalytics.registerViews(spark, goldPath)

      println("\n--- [OLAP 1] Top 10 Highest-Paying In-Demand Skills ---")
      OLAPAnalytics.topPayingSkills(spark).show(10, truncate = false)

      println("\n--- [OLAP 2] Top 3 Paying Roles per Category (Window Functions) ---")
      OLAPAnalytics.rankRolesByCategory(spark).show(15, truncate = false)

      println("\n--- [OLAP 3] Regional Rollup (Multi-dimensional Aggregation) ---")
      OLAPAnalytics.regionalRollup(spark).show(15, truncate = false)

      println("\n--- [OLAP 4] Remote vs On-site Market Dynamics ---")
      OLAPAnalytics.remoteWorkAnalysis(spark).show(truncate = false)

      println("\n--- [OLAP 5] Time-series Quarterly Growth ---")
      OLAPAnalytics.quarterlyGrowthTrends(spark).show(10, truncate = false)

      println("\n=====================================================================")
      println(" DATA WAREHOUSE PIPELINE COMPLETED SUCCESSFULLY!                     ")
      println("=====================================================================")

    } finally {
      spark.stop()
    }
  }
}
