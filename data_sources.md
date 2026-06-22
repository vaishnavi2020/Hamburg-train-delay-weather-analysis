# Data Sources

## Project Overview

This project combines real-time railway timetable data with historical weather observations to analyze train delay performance and evaluate the impact of weather conditions on railway operations in Hamburg, Germany.

The solution follows the Medallion Architecture (Bronze → Silver → Gold) implemented in Databricks.

---

# Source 1 — DB Timetables API (Streaming Source)

## Provider

Deutsche Bahn AG

## API

DB Timetables API

## Official Documentation

https://developers.deutschebahn.com/db-api-marketplace/apis/product/timetables

## Data Type

Real-time railway timetable and operational data

## Data Retrieved

* Train arrivals
* Train departures
* Delay information
* Platform changes
* Train cancellations
* Station timetable records

## Endpoints Used

| Endpoint                      | Purpose                 |
| ----------------------------- | ----------------------- |
| `/plan/{evaNo}/{date}/{hour}` | Scheduled timetable     |
| `/fchg/{evaNo}`               | Live changes and delays |
| `/station/{pattern}`          | Station lookup          |

## Data Format

* XML
* REST API

## Authentication

* DB-Client-Id
* DB-Api-Key

## Ingestion Method

The API data is retrieved using Python requests, parsed from XML format, and stored as raw files before ingestion into Databricks Bronze tables using Spark Structured Streaming.

## Bronze Table

```text
hamburg_railway_weather.bronze.hamburg_timetable
```

## Purpose

Provides live operational railway information required for delay, cancellation, and performance analysis.

---

# Source 2 — Meteostat Weather Data (Batch Source)

## Provider

Meteostat

## Official Documentation

https://dev.meteostat.net/

## Weather Station

Hamburg Airport (Station ID: 10147)

## Data Type

Historical hourly weather observations

## Data Retrieved

* Temperature
* Rainfall
* Humidity
* Wind Speed
* Weather Conditions

## Data Format

* CSV (gzip compressed)

## Access Method

Downloaded directly from Meteostat Bulk Data Interface.

Example:

```text
https://data.meteostat.net/hourly/{year}/{station}.csv.gz
```

## Ingestion Method

Weather files are downloaded in batch mode, decompressed, loaded into Pandas, converted to Spark DataFrames, and stored in Bronze tables.

## Bronze Table

```text
hamburg_railway_weather.bronze.hamburg_weather
```

## Purpose

Provides environmental context used to measure weather impact on train delay performance.

---

# Why These Sources Were Selected

| Feature          | DB Timetables API | Meteostat Weather Data |
| ---------------- | ----------------- | ---------------------- |
| Source Type      | Live API          | Batch Files            |
| Format           | XML               | CSV                    |
| Update Frequency | Real-time         | Historical             |
| Ingestion Type   | Streaming         | Batch                  |
| Domain           | Transportation    | Weather                |
| Authentication   | API Key           | Open Access            |

The combination of these sources satisfies the requirement for diverse data ingestion techniques while enabling meaningful business analysis.

---

# Data Pipeline Usage

## Bronze Layer

Raw ingestion tables:

* bronze.hamburg_timetable
* bronze.hamburg_weather

## Silver Layer

Cleaned and transformed datasets:

* silver.hamburg_timetable
* silver.hamburg_weather
* silver.timetable_weather_joined

## Gold Layer

Business-ready reporting datasets:

* gold.delay_performance
* gold.weather_delay_impact
* gold.weather_delay_lift

---

# Dashboards Produced

## Dashboard 1 — Train Delay Performance Analysis

Key metrics:

* Total Train Events
* Average Delay
* On-Time Rate
* Cancellation Rate

## Dashboard 2 — Weather Impact on Delays

Key metrics:

* Average Temperature
* Average Rainfall
* Average Delay (Rainy)
* Average Delay (Dry)

These dashboards provide operational and environmental insights into train performance at Hamburg Central Station.
