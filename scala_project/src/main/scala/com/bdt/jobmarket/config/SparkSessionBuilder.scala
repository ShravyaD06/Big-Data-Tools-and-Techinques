package com.bdt.jobmarket.config

import org.apache.spark.sql.SparkSession

/**
 * Factory for creating and configuring SparkSession with Big Data performance tuning.
 */
object SparkSessionBuilder {

  def buildSession(appName: String = "JobMarketDataWarehouse", master: Option[String] = None): SparkSession = {
    val builder = SparkSession.builder()
      .appName(appName)
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.sql.shuffle.partitions", "16")
      .config("spark.sql.autoBroadcastJoinThreshold", 10485760) // 10MB Broadcast Join threshold
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")

    master match {
      case Some(m) => builder.master(m).getOrCreate()
      case None    => builder.getOrCreate()
    }
  }
}
