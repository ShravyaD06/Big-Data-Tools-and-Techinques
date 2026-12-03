package com.bdt.jobmarket.etl

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import com.bdt.jobmarket.models.DomainModels

object BronzeIngestion {

  /**
   * Ingests raw job postings dataset, enforces schema, and appends audit metadata.
   */
  def ingestRawData(spark: SparkSession, inputPath: String, format: String = "csv"): DataFrame = {
    val reader = spark.read.format(format)

    val rawDf = if (format.equalsIgnoreCase("csv")) {
      reader
        .option("header", "true")
        .option("quote", "\"")
        .option("escape", "\"")
        .schema(DomainModels.RawJobPostingSchema)
        .load(inputPath)
    } else {
      reader.schema(DomainModels.RawJobPostingSchema).load(inputPath)
    }

    rawDf
      .withColumn("_ingest_timestamp", current_timestamp())
      .withColumn("_source_file", input_file_name())
  }
}
