# Databricks notebook source
from datetime import datetime
import requests

headers = {
    "DB-Client-Id": "4589fb42dd31f03d9b9b9094508b0580",
    "DB-Api-Key": "65aede16e31a100cfab0028ba8ffc964",
    "accept": "application/xml"
}

date = datetime.now().strftime("%y%m%d")
hour = datetime.now().strftime("%H")

url = f"https://apis.deutschebahn.com/db-api-marketplace/apis/timetables/v1/plan/8002553/{date}/{hour}"

response = requests.get(url, headers=headers)

print(response.status_code)
print(response.text[:5000])

# COMMAND ----------

# ==========================================
# 01_bronze_db_api_ingestion
# Hamburg Railway Weather Project
# ==========================================

import requests
from pyspark.sql import Row
from datetime import datetime

# -----------------------------
# Deutsche Bahn Credentials
# -----------------------------

CLIENT_ID = "4589fb42dd31f03d9b9b9094508b0580"
API_KEY = "65aede16e31a100cfab0028ba8ffc964"

headers = {
    "DB-Client-Id": CLIENT_ID,
    "DB-Api-Key": API_KEY,
    "accept": "application/xml"
}

# -----------------------------
# Hamburg Stations
# -----------------------------

stations = [
    ("Hamburg-Hbf", "8002549"),
    ("Hamburg-Altona", "8002553"),
    ("Hamburg-Dammtor", "8002548"),
    ("Hamburg-Airport", "8002547"),
    ("Hamburg-Harburg", "8000147")
]

# -----------------------------
# Collect XML Responses
# -----------------------------

rows = []

for station_name, eva in stations:

    url = f"https://apis.deutschebahn.com/db-api-marketplace/apis/timetables/v1/rchg/{eva}"

    try:

        response = requests.get(
            url,
            headers=headers,
            timeout=30
        )

        print(f"{station_name} -> {response.status_code}")

        row = Row(
            ingestion_time=datetime.now(),
            station=station_name,
            eva=eva,
            raw_xml=response.text
        )

        rows.append(row)

    except Exception as e:

        print(f"Error for {station_name}: {e}")

# -----------------------------
# Create DataFrame
# -----------------------------

bronze_train_df = spark.createDataFrame(rows)

display(bronze_train_df)

# -----------------------------
# Save Bronze Table
# -----------------------------

bronze_train_df.write \
    .format("delta") \
    .mode("append") \
    .saveAsTable(
        "hamburg_railway_weather.bronze.bronze_train_xml"
    )

print("Bronze Train XML saved successfully")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT *
# MAGIC FROM hamburg_railway_weather.bronze.bronze_train_xml
# MAGIC ORDER BY ingestion_time DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT DISTINCT station
# MAGIC FROM hamburg_railway_weather.bronze.bronze_train_xml;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC SELECT
# MAGIC     station,
# MAGIC     ingestion_time,
# MAGIC     LENGTH(raw_xml) AS xml_length
# MAGIC FROM hamburg_railway_weather.bronze.bronze_train_xml
# MAGIC ORDER BY xml_length DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC --NEW---

# COMMAND ----------

CATALOG = "hamburg_railway_weather"
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")
spark.sql("USE SCHEMA bronze")

# Landing volume/path that the streaming job watches for new timetable snapshot files.
# Unity Catalog Free Edition: use a Volume if available, otherwise fall back to a DBFS path.
timetable_landing_path = "/Volumes/hamburg_railway_weather/bronze/landing/timetable_stream/"
timetable_checkpoint_path = "/Volumes/hamburg_railway_weather/bronze/landing/_checkpoints/timetable/"

# If Volumes aren't set up yet, uncomment the DBFS fallback below instead:
# timetable_landing_path = "/FileStore/timetable_stream_landing/"
# timetable_checkpoint_path = "/FileStore/_checkpoints/timetable_bronze/"

try:
    dbutils.fs.mkdirs(timetable_landing_path)
    print(f"Timetable landing folder ready at: {timetable_landing_path}")
except Exception as e:
    print(f"Volume path not available ({e}); falling back to DBFS path.")
    timetable_landing_path = "/FileStore/timetable_stream_landing/"
    timetable_checkpoint_path = "/FileStore/_checkpoints/timetable_bronze/"
    dbutils.fs.mkdirs(timetable_landing_path)
    print(f"Using DBFS landing folder: {timetable_landing_path}")

# COMMAND ----------

DB_CLIENT_ID = "4589fb42dd31f03d9b9b9094508b0580"
DB_API_KEY = "65aede16e31a100cfab0028ba8ffc964"

DB_API_HEADERS = {
    "DB-Client-Id": DB_CLIENT_ID,
    "DB-Api-Key": DB_API_KEY,
    "accept": "application/xml",
}

BASE_URL = "https://apis.deutschebahn.com/db-api-marketplace/apis/timetables/v1"

# COMMAND ----------

import requests
import xml.etree.ElementTree as ET

def lookup_station(name: str):
    url = f"{BASE_URL}/station/{name}"
    resp = requests.get(url, headers=DB_API_HEADERS, timeout=30)
    resp.raise_for_status()
    root = ET.fromstring(resp.content)
    station = root.find("station")
    return station.attrib if station is not None else None

hamburg_station = lookup_station("Hamburg Hbf")
print(f"Station lookup result: {hamburg_station}")

HAMBURG_EVA = hamburg_station["eva"] if hamburg_station else "8002549"
print(f"Using EVA number: {HAMBURG_EVA}")

# COMMAND ----------

from datetime import datetime, timedelta, timezone
import pandas as pd

def fetch_plan(eva: str, date_str: str, hour_str: str):
    """date_str format YYMMDD, hour_str format HH (two digits)."""
    url = f"{BASE_URL}/plan/{eva}/{date_str}/{hour_str}"
    resp = requests.get(url, headers=DB_API_HEADERS, timeout=30)
    resp.raise_for_status()
    return resp.content

def fetch_changes(eva: str):
    url = f"{BASE_URL}/fchg/{eva}"
    resp = requests.get(url, headers=DB_API_HEADERS, timeout=30)
    resp.raise_for_status()
    return resp.content

def parse_timetable_xml(xml_bytes, is_change_feed: bool = False):
    """Parses a <timetable> XML document into a list of flat row dicts."""
    root = ET.fromstring(xml_bytes)
    rows = []
    for s in root.findall("s"):
        stop_id = s.attrib.get("id")
        tl = s.find("tl")
        category = tl.attrib.get("c") if tl is not None else None
        train_number = tl.attrib.get("n") if tl is not None else None

        ar = s.find("ar")
        dp = s.find("dp")

        def event_fields(event_el):
            if event_el is None:
                return {"planned_time": None, "changed_time": None, "planned_platform": None, "changed_platform": None}
            return {
                "planned_time": event_el.attrib.get("pt"),
                "changed_time": event_el.attrib.get("ct"),
                "planned_platform": event_el.attrib.get("pp"),
                "changed_platform": event_el.attrib.get("cp"),
            }

        ar_fields = event_fields(ar)
        dp_fields = event_fields(dp)

        rows.append({
            "stop_id": stop_id,
            "category": category,
            "train_number": train_number,
            "ar_planned_time": ar_fields["planned_time"],
            "ar_changed_time": ar_fields["changed_time"],
            "ar_planned_platform": ar_fields["planned_platform"],
            "ar_changed_platform": ar_fields["changed_platform"],
            "dp_planned_time": dp_fields["planned_time"],
            "dp_changed_time": dp_fields["changed_time"],
            "dp_planned_platform": dp_fields["planned_platform"],
            "dp_changed_platform": dp_fields["changed_platform"],
            "is_change_record": is_change_feed,
        })
    return rows

# COMMAND ----------

now_utc = datetime.now(timezone.utc)

all_plan_rows = []
for hours_back in range(0, 4):
    slice_time = now_utc - timedelta(hours=hours_back)
    date_str = slice_time.strftime("%y%m%d")
    hour_str = slice_time.strftime("%H")
    try:
        xml_bytes = fetch_plan(HAMBURG_EVA, date_str, hour_str)
        rows = parse_timetable_xml(xml_bytes, is_change_feed=False)
        all_plan_rows.extend(rows)
        print(f"Fetched plan slice {date_str} {hour_str}:00 — {len(rows)} stops")
    except requests.exceptions.HTTPError as e:
        print(f"Slice {date_str} {hour_str}:00 unavailable: {e}")

print(f"Total planned-timetable rows: {len(all_plan_rows)}")

try:
    fchg_bytes = fetch_changes(HAMBURG_EVA)
    change_rows = parse_timetable_xml(fchg_bytes, is_change_feed=True)
    print(f"Fetched {len(change_rows)} live change records.")
except requests.exceptions.HTTPError as e:
    change_rows = []
    print(f"Changes feed unavailable: {e}")

# COMMAND ----------

all_rows = all_plan_rows + change_rows
df_timetable = pd.DataFrame(all_rows)

snapshot_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
fname = f"timetable_snapshot_{snapshot_ts}.csv"

full_path = timetable_landing_path + fname
df_timetable.to_csv(full_path, index=False)
print(f"Wrote snapshot file: {fname} ({len(df_timetable)} rows)")
display(dbutils.fs.ls(timetable_landing_path))

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, col

timetable_stream_schema = """
    stop_id STRING, category STRING, train_number STRING,
    ar_planned_time STRING, ar_changed_time STRING,
    ar_planned_platform STRING, ar_changed_platform STRING,
    dp_planned_time STRING, dp_changed_time STRING,
    dp_planned_platform STRING, dp_changed_platform STRING,
    is_change_record BOOLEAN
"""

try:
    timetable_stream_df = (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .schema(timetable_stream_schema)
        .load(timetable_landing_path)
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", col("_metadata.file_path"))

    )
    stream_format_used = "Auto Loader (cloudFiles)"
except Exception as e:
    print(f"Auto Loader unavailable ({e}); falling back to plain file source streaming.")
    timetable_stream_df = (
        spark.readStream
        .format("csv")
        .option("header", "true")
        .schema(timetable_stream_schema)
        .option("maxFilesPerTrigger", 1)
        .load(timetable_landing_path)
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", input_file_name())
    )
    stream_format_used = "plain file source"

print(f"Streaming format in use: {stream_format_used}")

query = (
    timetable_stream_df.writeStream
    .format("delta")
    .option("checkpointLocation", timetable_checkpoint_path)
    .outputMode("append")
    .trigger(availableNow=True)
    .table(f"{CATALOG}.bronze.hamburg_timetable")
)
query.awaitTermination()
print("Streaming ingestion of DB Timetables data complete (availableNow trigger).")
display(spark.table(f"{CATALOG}.bronze.hamburg_timetable").limit(20))

# COMMAND ----------

print(f"Row count in bronze.hamburg_timetable: {spark.table(f'{CATALOG}.bronze.hamburg_timetable').count()}")
