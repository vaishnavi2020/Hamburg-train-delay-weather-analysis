# Databricks notebook source
CATALOG = "hamburg_railway_weather"
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
spark.sql("USE SCHEMA silver")

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    concat_ws,
    lpad,
    to_timestamp,
    to_date,
    hour as spark_hour,
    when
)

bronze_weather = spark.table(
    "hamburg_railway_weather.bronze.hamburg_weather"
)

silver_weather = (
    bronze_weather
    .withColumn(
        "ObservationTimestamp",
        to_timestamp(
            concat_ws(
                " ",
                concat_ws(
                    "-",
                    col("year"),
                    lpad(col("month").cast("string"), 2, "0"),
                    lpad(col("day").cast("string"), 2, "0")
                ),
                lpad(col("hour").cast("string"), 2, "0")
            ),
            "yyyy-MM-dd HH"
        )
    )
    .withColumn(
        "ObservationDate",
        to_date(col("ObservationTimestamp"))
    )
    .withColumn(
        "ObservationHour",
        spark_hour(col("ObservationTimestamp"))
    )
    .withColumn(
        "TemperatureC",
        col("temp").cast("double")
    )
    .withColumn(
        "HumidityPct",
        col("rhum").cast("double")
    )
    .withColumn(
        "PrecipitationMm",
        col("prcp").cast("double")
    )
    .withColumn(
        "WeatherCondition",
        when(col("PrecipitationMm") >= 1, "Rainy")
        .when(col("PrecipitationMm") > 0, "Light Rain")
        .otherwise("Dry")
    )
    .select(
        "ObservationTimestamp",
        "ObservationDate",
        "ObservationHour",
        "TemperatureC",
        "HumidityPct",
        "PrecipitationMm",
        "WeatherCondition"
    )
)

(
    silver_weather.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(
        "hamburg_railway_weather.silver.hamburg_weather"
    )
)

print(f"silver.hamburg_weather rows: {silver_weather.count():,}")

display(
    silver_weather.orderBy(
        col("ObservationTimestamp").desc()
    ).limit(10)
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM hamburg_railway_weather.silver.hamburg_weather;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM hamburg_railway_weather.silver.timetable_weather_joined;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM hamburg_railway_weather.silver.timetable_weather_joined
# MAGIC LIMIT 10;