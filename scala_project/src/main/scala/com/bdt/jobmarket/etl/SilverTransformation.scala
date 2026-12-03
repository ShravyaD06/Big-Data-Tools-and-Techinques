package com.bdt.jobmarket.etl

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.DoubleType

object SilverTransformation {

  /**
   * Cleans raw bronze data, standardizes strings, parses complex salary representations
   * into annual USD, extracts geographic dimensions, and tokenizes skill arrays.
   */
  def cleanAndStandardize(dfBronze: DataFrame): DataFrame = {
    dfBronze
      // 1. Text normalization
      .withColumn("title_clean", trim(initcap(col("title"))))
      .withColumn("company_clean", trim(col("company")))
      .withColumn("industry_clean", when(col("industry").isNull, "Unspecified").otherwise(trim(col("industry"))))
      .withColumn("company_rating_clean", coalesce(col("company_rating"), lit(3.8)))
      .withColumn("date_posted_clean", to_date(col("posted_date"), "yyyy-MM-dd"))

      // 2. Workplace & Remote flags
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

      // 4. Advanced Salary Parsing (Regex & Normalization to Annual USD)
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

      // 5. Skills Array
      .withColumn("skills_array", split(regexp_replace(col("required_skills"), ";", ","), ",\\s*"))
      .filter(col("job_id").isNotNull)
  }
}
