# Databricks notebook source
# MAGIC %md
# MAGIC ---New---

# COMMAND ----------

CATALOG = "hamburg_railway_weather"
spark.sql(f"USE CATALOG {CATALOG}")
spark.sql("CREATE SCHEMA IF NOT EXISTS bronze")
spark.sql("USE SCHEMA bronze")

METEOSTAT_STATION_ID = "10147"  # Hamburg Airport / Hamburg-Fuhlsbüttel

# COMMAND ----------

import requests
import gzip
import io
import pandas as pd
from datetime import datetime

def fetch_meteostat_hourly_year(station_id: str, year: int) -> pd.DataFrame:
    url = f"https://data.meteostat.net/hourly/{year}/{station_id}.csv.gz"
    resp = requests.get(url, timeout=60)
    resp.raise_for_status()
    with gzip.GzipFile(fileobj=io.BytesIO(resp.content)) as f:
        # Meteostat bulk hourly files DO include a header row (column names match the
        # parameter codes documented at https://dev.meteostat.net/parameters?g=hourly&d=1),
        # plus a "_source" companion column for each data column. We read the header as-is
        # rather than hardcoding column names/order, which is more robust to any future
        # changes in the file's exact column set.
        df = pd.read_csv(f, header=0)
    df["year_pulled"] = year
    return df

# COMMAND ----------

# COMMAND ----------

# Pull every year that overlaps with the live timetable data collection window.
# Extend this list if you also want historical years for a longer weather baseline.
current_year = datetime.now().year
years_to_pull = [2024, 2025, 2026]

print(f"Pulling Meteostat hourly data for station {METEOSTAT_STATION_ID}, years: {years_to_pull}")

all_years_df = []
for year in years_to_pull:
    try:
        df_year = fetch_meteostat_hourly_year(METEOSTAT_STATION_ID, year)
        all_years_df.append(df_year)
        print(f"  {year}: {len(df_year)} hourly rows")
    except requests.exceptions.HTTPError as e:
        print(f"  {year}: unavailable ({e})")

df_weather_raw = pd.concat(all_years_df, ignore_index=True)
print(f"Total rows pulled: {len(df_weather_raw)}")
print(f"Actual columns returned by Meteostat: {list(df_weather_raw.columns)}")
df_weather_raw.head(10)

# COMMAND ----------

from pyspark.sql.functions import current_timestamp, lit

df_weather_bronze = spark.createDataFrame(df_weather_raw)
df_weather_bronze = (
    df_weather_bronze
    .withColumn("station_id", lit(METEOSTAT_STATION_ID))
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", lit("meteostat_bulk_hourly_10147"))
)

(
    df_weather_bronze.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(f"{CATALOG}.bronze.hamburg_weather")
)

print("bronze.hamburg_weather written.")
display(spark.table(f"{CATALOG}.bronze.hamburg_weather").limit(10))

# COMMAND ----------

print(f"Row count in bronze.hamburg_weather: {spark.table(f'{CATALOG}.bronze.hamburg_weather').count()}")
