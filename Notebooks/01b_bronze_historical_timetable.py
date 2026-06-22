# Databricks notebook source
# MAGIC Citation: Brömmel, P. (2026). Deutsche Bahn Data [Dataset].
# MAGIC https://github.com/piebro/deutsche-bahn-data
# MAGIC HuggingFace: https://huggingface.co/datasets/piebro/deutsche-bahn-data
# MAGIC Licensed CC BY 4.0 by Deutsche Bahn.
CATALOG = "hamburg_railway_weather"
spark.sql(f"USE CATALOG {CATALOG}")

# COMMAND ----------

# MAGIC %pip install huggingface_hub
# MAGIC

# COMMAND ----------

import requests
import pandas as pd
import io
import gc

from pyspark.sql.functions import current_timestamp, lit

HF_BASE = "https://huggingface.co/datasets/piebro/deutsche-bahn-data/resolve/main/monthly_processed_data"

months = [
    (2025,12),
    (2026,1),
    (2026,2),
    (2026,3),
    (2026,4),
    (2026,5)
]

for year, month in months:

    try:
        print(f"\nLoading {year}-{month:02d}")

        url = f"{HF_BASE}/data-{year}-{month:02d}.parquet"

        resp = requests.get(
            url,
            timeout=180,
            headers={"User-Agent":"Mozilla/5.0"}
        )
        resp.raise_for_status()

        pdf = pd.read_parquet(io.BytesIO(resp.content))

        pdf = pdf[
            pdf["station_name"].str.contains(
                "Hamburg Hbf",
                na=False
            )
        ]

        print(f"Rows found: {len(pdf):,}")

        sdf = spark.createDataFrame(pdf)

        (
            sdf
            .withColumn("_ingested_at", current_timestamp())
            .withColumn(
                "_source_file",
                lit(f"data-{year}-{month:02d}.parquet")
            )
            .write
            .format("delta")
            .mode("append")
            .saveAsTable(
                "hamburg_railway_weather.bronze.hamburg_timetable_historical"
            )
        )

        print(f"Loaded {len(pdf):,} rows")

        del pdf
        del sdf
        del resp
        gc.collect()

    except Exception as e:
        print(f"{year}-{month:02d} FAILED")
        print(e)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*)
# MAGIC FROM hamburg_railway_weather.bronze.hamburg_timetable_historical;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC MIN(time) AS first_record,
# MAGIC MAX(time) AS last_record
# MAGIC FROM hamburg_railway_weather.bronze.hamburg_timetable_historical;

# COMMAND ----------

from pyspark.sql.functions import (
    col,
    to_date,
    hour,
    when,
    lit
)

bronze_hist = spark.table(
    "hamburg_railway_weather.bronze.hamburg_timetable_historical"
)

silver_hist = (
    bronze_hist
    .withColumn(
        "EventTimestamp",
        col("time").cast("timestamp")
    )
    .withColumn(
        "EventDate",
        to_date(col("EventTimestamp"))
    )
    .withColumn(
        "EventHour",
        hour(col("EventTimestamp"))
    )
    .withColumn(
        "DelayMinutes",
        col("delay_in_min").cast("double")
    )
    .withColumn(
        "IsDelayed",
        when(col("delay_in_min") > 0, True).otherwise(False)
    )
    .select(
        col("eva").alias("StopId"),
        col("train_type").alias("TrainCategory"),
        col("train_number").alias("TrainNumber"),

        col("EventTimestamp"),
        col("EventDate"),
        col("EventHour"),

        col("DelayMinutes"),

        col("DelayMinutes").alias("ArrivalDelayMinutes"),
        col("DelayMinutes").alias("DepartureDelayMinutes"),

        col("is_canceled").alias("IsCanceled"),
        col("IsDelayed"),

        lit(None).cast("string").alias("PlannedPlatform"),
        lit(None).cast("string").alias("ChangedPlatform")
    )
    .filter(col("EventTimestamp").isNotNull())
    .dropDuplicates(
        ["StopId", "TrainNumber", "EventTimestamp"]
    )
)

print(f"Silver rows: {silver_hist.count():,}")

display(silver_hist.limit(5))

# COMMAND ----------

# Capture BEFORE count for the before/after proof screenshot
before_count = spark.table(f"{CATALOG}.silver.hamburg_timetable").count()
print(f"BEFORE: silver.hamburg_timetable has {before_count:,} rows")

# COMMAND ----------


(
    silver_hist.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")
    .saveAsTable(f"{CATALOG}.silver.hamburg_timetable")
)

after_count = spark.table(f"{CATALOG}.silver.hamburg_timetable").count()
print(f"AFTER:  silver.hamburg_timetable has {after_count:,} rows")
print(f"Rows added: {after_count - before_count:,}")
print("")
print("=== THIS IS YOUR BEFORE/AFTER PROOF SCREENSHOT ===")
print(f"BEFORE: {before_count:,} rows  -->  AFTER: {after_count:,} rows")
print(f"New data added: {after_count - before_count:,} historical train events")
print(f"Dashboard will now reflect 18+ months of real Hamburg Hbf delay data.")


# COMMAND ----------

print("Silver tables summary:")
for t in spark.sql(f"SHOW TABLES IN {CATALOG}.silver").collect():
    count = spark.table(f"{CATALOG}.silver.{t.tableName}").count()
    print(f"  {t.tableName}: {count:,} rows")