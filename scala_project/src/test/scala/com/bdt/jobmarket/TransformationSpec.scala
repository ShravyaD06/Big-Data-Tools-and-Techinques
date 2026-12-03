package com.bdt.jobmarket

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.Row
import com.bdt.jobmarket.etl.SilverTransformation
import com.bdt.jobmarket.models.DomainModels

class TransformationSpec extends AnyFlatSpec with Matchers {

  "SilverTransformation" should "parse hourly salary and convert to annual USD" in {
    val spark = SparkSession.builder()
      .appName("TestSession")
      .master("local[1]")
      .getOrCreate()

    import spark.implicits._

    val testData = Seq(
      ("JOB-1", "Software Engineer", "Engineering", "Google", "Tech", "5000+", 4.5, "San Francisco, CA, USA", "Remote", "$50 - $70 / hr", "Mid", 3, "Scala,Spark", "2024-01-01", 10, "Full-time", "Desc")
    )

    val rdd = spark.sparkContext.parallelize(testData).map(t => Row.fromTuple(t))
    val dfRaw = spark.createDataFrame(rdd, DomainModels.RawJobPostingSchema)

    val dfSilver = SilverTransformation.cleanAndStandardize(dfRaw)
    val row = dfSilver.select("min_salary_usd", "max_salary_usd", "avg_salary_usd", "is_remote").first()

    // 50 * 2080 = 104,000; 70 * 2080 = 145,600; avg = 124,800
    row.getAs[Double]("min_salary_usd") should be (104000.0 +- 1.0)
    row.getAs[Double]("max_salary_usd") should be (145600.0 +- 1.0)
    row.getAs[Double]("avg_salary_usd") should be (124800.0 +- 1.0)
    row.getAs[Boolean]("is_remote") should be (true)

    spark.stop()
  }
}
