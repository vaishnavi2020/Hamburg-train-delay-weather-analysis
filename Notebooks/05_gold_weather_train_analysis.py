# Databricks notebook source
CATALOG = "hamburg_railway_weather"
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql("USE SCHEMA gold")

from pyspark.sql.functions import (
    col, count, sum as spark_sum, avg as spark_avg, round as spark_round, when
)

# COMMAND ----------

silver_timetable = spark.table(f"{CATALOG}.silver.hamburg_timetable")
silver_weather = spark.table(f"{CATALOG}.silver.hamburg_weather")

silver_timetable_weather = (
    silver_timetable
    .join(
        silver_weather,
        (silver_timetable.EventDate == silver_weather.ObservationDate)
        & (silver_timetable.EventHour == silver_weather.ObservationHour),
        "left"
    )
    .drop("ObservationDate", "ObservationHour")
)

(
    silver_timetable_weather.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.silver.timetable_weather_joined")
)

print(f"silver.timetable_weather_joined: {silver_timetable_weather.count()} rows")
display(silver_timetable_weather.limit(10))


# COMMAND ----------

gold_delay_performance = (
    silver_timetable
    .groupBy("TrainCategory", "EventHour")
    .agg(
        count("*").alias("TotalEvents"),
        spark_sum(when(col("IsDelayed"), 1).otherwise(0)).alias("DelayedEvents"),
        spark_round(spark_avg("DelayMinutes"), 2).alias("AvgDelayMinutes"),
        spark_round(spark_avg(when(col("IsDelayed"), col("DelayMinutes"))), 2).alias("AvgDelayMinutesWhenLate"),
    )
    .withColumn(
        "DelayRatePct",
        spark_round((col("DelayedEvents") / col("TotalEvents")) * 100, 2)
    )
    .orderBy("EventHour")
)

(
    gold_delay_performance.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.gold.delay_performance")
)

print(f"gold.delay_performance: {gold_delay_performance.count()} rows")
display(gold_delay_performance.limit(20))

# COMMAND ----------

gold_weather_delay = (
    silver_timetable_weather
    .groupBy("WeatherCondition")
    .agg(
        count("*").alias("TotalEvents"),
        spark_sum(when(col("IsDelayed"), 1).otherwise(0)).alias("DelayedEvents"),
        spark_round(spark_avg("DelayMinutes"), 2).alias("AvgDelayMinutes"),
        spark_round(spark_avg("PrecipitationMm"), 2).alias("AvgPrecipitationMm"),
        spark_round(spark_avg("TemperatureC"), 1).alias("AvgTemperatureC"),
    )
    .withColumn(
        "DelayRatePct",
        spark_round((col("DelayedEvents") / col("TotalEvents")) * 100, 2)
    )
    .orderBy(col("AvgDelayMinutes").desc())
)

(
    gold_weather_delay.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.gold.weather_delay_impact")
)

print(f"gold.weather_delay_impact: {gold_weather_delay.count()} rows")
display(gold_weather_delay)

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, DoubleType, StringType

available_conditions = {
    r["WeatherCondition"]: r["AvgDelayMinutes"]
    for r in gold_weather_delay.select("WeatherCondition", "AvgDelayMinutes").collect()
}
print(f"Weather conditions with matched train events so far: {list(available_conditions.keys())}")

dry_avg = available_conditions.get("Dry")

if "Rainy" in available_conditions:
    wet_label = "Rainy"
    wet_avg = available_conditions["Rainy"]
elif "Light Rain" in available_conditions:
    wet_label = "Light Rain"
    wet_avg = available_conditions["Light Rain"]
else:
    wet_label = None
    wet_avg = None

if wet_avg is not None and dry_avg:
    lift_pct = round(((wet_avg - dry_avg) / dry_avg) * 100, 2)
    kpi_status = f"Comparing '{wet_label}' vs 'Dry' (based on data collected so far)."
elif dry_avg is not None and wet_avg is None:
    lift_pct = None
    kpi_status = (
        "No rainy/light-rain hours have matched a live train event yet — only 'Dry' hours "
        "are covered so far. Re-run notebooks 01, 03, and 05 later to collect events during "
        "wet weather and populate this KPI."
    )
else:
    lift_pct = None
    kpi_status = "Not enough data yet in either weather category to compute this KPI."

print(f"HEADLINE KPI STATUS: {kpi_status}")
print(f"HEADLINE KPI VALUE: {lift_pct}% difference" if lift_pct is not None else "HEADLINE KPI VALUE: not available yet")

# COMMAND ----------

lift_schema = StructType([
    StructField("WetConditionLabel", StringType(), True),
    StructField("WetAvgDelayMinutes", DoubleType(), True),
    StructField("DryAvgDelayMinutes", DoubleType(), True),
    StructField("RainyVsDryDelayLiftPct", DoubleType(), True),
    StructField("KpiStatus", StringType(), True),
])

wet_avg_f = float(wet_avg) if wet_avg is not None else None
dry_avg_f = float(dry_avg) if dry_avg is not None else None
lift_pct_f = float(lift_pct) if lift_pct is not None else None

gold_weather_delay_lift = spark.createDataFrame(
    [(wet_label, wet_avg_f, dry_avg_f, lift_pct_f, kpi_status)],
    schema=lift_schema
)

(
    gold_weather_delay_lift.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.gold.weather_delay_lift")
)

display(gold_weather_delay_lift)


# COMMAND ----------

print("Gold tables:")
for t in spark.sql(f"SHOW TABLES IN {CATALOG}.gold").collect():
    print(" -", t.tableName)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM hamburg_railway_weather.silver.timetable_weather_joined;