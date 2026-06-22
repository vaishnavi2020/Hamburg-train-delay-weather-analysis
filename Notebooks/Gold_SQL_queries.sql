-- Databricks notebook source
CREATE SCHEMA IF NOT EXISTS hamburg_railway_weather.gold;

-- COMMAND ----------

CREATE OR REPLACE TABLE hamburg_railway_weather.gold.delay_performance AS
SELECT
    EventDate,
    EventHour,
    TrainCategory,
    COUNT(*) AS TrainEvents,
    AVG(DelayMinutes) AS AvgDelayMinutes,
    SUM(CASE WHEN IsDelayed THEN 1 ELSE 0 END) AS DelayedEvents
FROM hamburg_railway_weather.silver.hamburg_timetable
GROUP BY EventDate, EventHour, TrainCategory;

-- COMMAND ----------

CREATE OR REPLACE TABLE hamburg_railway_weather.gold.weather_delay_impact AS
SELECT
    WeatherCondition,
    ROUND(AVG(DelayMinutes),2) AS AvgDelayMinutes,
    COUNT(*) AS TrainEvents,
    ROUND(
        100.0 *
        SUM(CASE WHEN IsDelayed THEN 1 ELSE 0 END)
        / COUNT(*),
        2
    ) AS DelayRatePct
FROM hamburg_railway_weather.silver.timetable_weather_joined
GROUP BY WeatherCondition;

-- COMMAND ----------

SHOW TABLES IN hamburg_railway_weather.gold;

-- COMMAND ----------

SELECT COUNT(*)
FROM hamburg_railway_weather.gold.delay_performance;

-- COMMAND ----------

SELECT COUNT(*)
FROM hamburg_railway_weather.gold.weather_delay_impact;

-- COMMAND ----------

SELECT *
FROM hamburg_railway_weather.gold.weather_delay_impact;

-- COMMAND ----------

SELECT *
FROM hamburg_railway_weather.gold.delay_performance
LIMIT 20;

-- COMMAND ----------

SHOW TABLES IN hamburg_railway_weather.bronze;

-- COMMAND ----------

SHOW TABLES IN hamburg_railway_weather.silver;

-- COMMAND ----------

SHOW TABLES IN hamburg_railway_weather.gold;

-- COMMAND ----------

SELECT COUNT(*)
FROM hamburg_railway_weather.bronze.hamburg_timetable_historical;

-- COMMAND ----------

SELECT COUNT(*)
FROM hamburg_railway_weather.silver.hamburg_weather;

-- COMMAND ----------

SELECT COUNT(*)
FROM hamburg_railway_weather.silver.timetable_weather_joined;

-- COMMAND ----------

SELECT
EventHour,
AVG(DelayMinutes) AS AvgDelay
FROM hamburg_railway_weather.silver.hamburg_timetable
GROUP BY EventHour
ORDER BY EventHour;

-- COMMAND ----------

SELECT
TrainCategory,
AVG(DelayMinutes) AS AvgDelay
FROM hamburg_railway_weather.silver.hamburg_timetable
GROUP BY TrainCategory
ORDER BY AvgDelay DESC;

-- COMMAND ----------

SELECT *
FROM hamburg_railway_weather.gold.weather_delay_impact;

-- COMMAND ----------

SELECT
ROUND(TemperatureC) AS TempBand,
AVG(DelayMinutes) AS AvgDelay
FROM hamburg_railway_weather.silver.timetable_weather_joined
GROUP BY ROUND(TemperatureC)
ORDER BY TempBand;