# Databricks notebook source
from pyspark.sql.functions import *
from pyspark.sql.types import *
import xml.etree.ElementTree as ET
import xml.etree.ElementTree as ET
from pyspark.sql import Row

# COMMAND ----------

from pyspark.sql.functions import length

bronze_df = (
    spark.table(
        "hamburg_railway_weather.bronze.bronze_train_xml"
    )
    .filter(length("raw_xml") > 500)
)

display(bronze_df)

# COMMAND ----------

from pyspark.sql.functions import length

display(
    bronze_df.select(
        "station",
        length("raw_xml").alias("xml_length")
    ).orderBy("xml_length", ascending=False)
)

# COMMAND ----------

from pyspark.sql.functions import length

largest_xml = (
    bronze_df
    .withColumn("xml_length", length("raw_xml"))
    .orderBy("xml_length", ascending=False)
    .first()["raw_xml"]
)

print(largest_xml[:3000])

# COMMAND ----------

def parse_xml(xml_string, station, eva, ingestion_time):

    root = ET.fromstring(xml_string)

    rows = []

    for train in root.findall("s"):

        tl = train.find("tl")
        ar = train.find("ar")
        dp = train.find("dp")

        rows.append({
            "station": station,
            "eva": eva,

            "train_type": tl.attrib.get("c") if tl is not None else None,
            "train_number": tl.attrib.get("n") if tl is not None else None,

            "arrival_time": ar.attrib.get("pt") if ar is not None else None,
            "departure_time": dp.attrib.get("pt") if dp is not None else None,

            "platform":
                ar.attrib.get("pp")
                if ar is not None
                else (
                    dp.attrib.get("pp")
                    if dp is not None
                    else None
                ),

            "ingestion_time": ingestion_time
        })

    return rows

# COMMAND ----------

all_rows = []

# COMMAND ----------

for row in bronze_df.collect():

    parsed_rows = parse_xml(
        row["raw_xml"],
        row["station"],
        row["eva"],
        row["ingestion_time"]
    )

    all_rows.extend(parsed_rows)

# COMMAND ----------

silver_df = spark.createDataFrame(all_rows)

display(silver_df)

# COMMAND ----------

display(
    silver_df.filter(
        silver_df.train_type.isNotNull()
    )
)

# COMMAND ----------

print("Total rows:", silver_df.count())

print(
    "Rows with train info:",
    silver_df.filter(
        silver_df.train_type.isNotNull()
    ).count()
)

# COMMAND ----------

silver_df.write \
    .mode("overwrite") \
    .saveAsTable(
        "hamburg_railway_weather.silver.silver_train_events"
    )

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM hamburg_railway_weather.silver.silver_train_events
# MAGIC LIMIT 20;

# COMMAND ----------

bronze_df = spark.table(
    "hamburg_railway_weather.bronze.bronze_train_xml"
)

xml_string = bronze_df.select("raw_xml").first()[0]

print(xml_string[:3000])

# COMMAND ----------

import xml.etree.ElementTree as ET

root = ET.fromstring(xml_string)

print(root.tag)

for child in root:
    print(child.tag)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC station,
# MAGIC length(raw_xml) AS xml_length
# MAGIC FROM hamburg_railway_weather.bronze.bronze_train_xml
# MAGIC ORDER BY xml_length DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC --NEW--

# COMMAND ----------

CATALOG = "hamburg_railway_weather"
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql("CREATE SCHEMA IF NOT EXISTS silver")
spark.sql("USE SCHEMA silver")

# COMMAND ----------

from pyspark.sql.functions import (
    col, to_timestamp, when, coalesce, unix_timestamp, round as spark_round,
    hour as spark_hour, to_date, concat, lit
)

bronze_timetable = spark.table(f"{CATALOG}.bronze.hamburg_timetable")

# COMMAND ----------

def parse_db_timestamp(colname):
    return to_timestamp(
        when(col(colname).isNotNull(), concat(lit("20"), col(colname))),
        "yyyyMMddHHmm"
    )

silver_timetable = (
    bronze_timetable
    .withColumn("ar_planned_ts", parse_db_timestamp("ar_planned_time"))
    .withColumn("ar_changed_ts", parse_db_timestamp("ar_changed_time"))
    .withColumn("dp_planned_ts", parse_db_timestamp("dp_planned_time"))
    .withColumn("dp_changed_ts", parse_db_timestamp("dp_changed_time"))
    .withColumn("EventTimestamp", coalesce(col("dp_planned_ts"), col("ar_planned_ts")))
    .withColumn(
        "ArrivalDelayMinutes",
        when(
            col("ar_changed_ts").isNotNull(),
            spark_round((unix_timestamp("ar_changed_ts") - unix_timestamp("ar_planned_ts")) / 60, 1)
        )
    )
    .withColumn(
        "DepartureDelayMinutes",
        when(
            col("dp_changed_ts").isNotNull(),
            spark_round((unix_timestamp("dp_changed_ts") - unix_timestamp("dp_planned_ts")) / 60, 1)
        )
    )
    .withColumn("DelayMinutes", coalesce(col("DepartureDelayMinutes"), col("ArrivalDelayMinutes")))
    .withColumn("IsDelayed", when(col("DelayMinutes") > 0, True).otherwise(False))
    .withColumn("EventDate", to_date(col("EventTimestamp")))
    .withColumn("EventHour", spark_hour(col("EventTimestamp")))
    .filter(col("EventTimestamp").isNotNull())
    .dropDuplicates(["stop_id", "train_number", "EventTimestamp"])
    .select(
        col("stop_id").alias("StopId"),
        col("category").alias("TrainCategory"),
        col("train_number").alias("TrainNumber"),
        "EventTimestamp", "EventDate", "EventHour",
        "ArrivalDelayMinutes", "DepartureDelayMinutes", "DelayMinutes", "IsDelayed",
        col("dp_planned_platform").alias("PlannedPlatform"),
        col("dp_changed_platform").alias("ChangedPlatform"),
    )
)

(
    silver_timetable.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.silver.hamburg_timetable")
)

print(f"silver.hamburg_timetable: {silver_timetable.count()} rows")
display(silver_timetable.orderBy(col("EventTimestamp").desc()).limit(10))