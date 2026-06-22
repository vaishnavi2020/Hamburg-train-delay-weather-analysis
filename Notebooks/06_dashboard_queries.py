# Databricks notebook source


CATALOG = "hamburg_railway_weather"
spark.sql(f"USE CATALOG {CATALOG}")


# COMMAND ----------

df_tile0 = spark.sql("""
    SELECT
      WetConditionLabel,
      WetAvgDelayMinutes,
      DryAvgDelayMinutes,
      RainyVsDryDelayLiftPct,
      KpiStatus
    FROM gold.weather_delay_lift
""")
display(df_tile0)


# COMMAND ----------

df_tile1 = spark.sql("""
    SELECT
      EventHour,
      SUM(TotalEvents) AS TotalEvents,
      SUM(DelayedEvents) AS DelayedEvents,
      ROUND(SUM(DelayedEvents) * 100.0 / SUM(TotalEvents), 2) AS DelayRatePct
    FROM gold.delay_performance
    GROUP BY EventHour
    ORDER BY EventHour
""")
display(df_tile1)

# COMMAND ----------

df_tile2 = spark.sql("""
    SELECT
      TrainCategory,
      SUM(TotalEvents) AS TotalEvents,
      ROUND(AVG(AvgDelayMinutes), 2) AS AvgDelayMinutes,
      ROUND(SUM(DelayedEvents) * 100.0 / SUM(TotalEvents), 2) AS DelayRatePct
    FROM gold.delay_performance
    GROUP BY TrainCategory
    ORDER BY AvgDelayMinutes DESC
""")
display(df_tile2)

# COMMAND ----------

df_tile3 = spark.sql("""
    SELECT
      EventHour,
      TrainCategory,
      TotalEvents,
      DelayedEvents,
      DelayRatePct,
      AvgDelayMinutesWhenLate
    FROM gold.delay_performance
    WHERE TotalEvents >= 3
    ORDER BY DelayRatePct DESC
    LIMIT 10
""")
display(df_tile3)


# COMMAND ----------

df_tile4 = spark.sql("""
    SELECT
      WeatherCondition,
      TotalEvents,
      DelayedEvents,
      DelayRatePct,
      AvgDelayMinutes,
      AvgPrecipitationMm,
      AvgTemperatureC
    FROM gold.weather_delay_impact
    ORDER BY AvgDelayMinutes DESC
""")
display(df_tile4)


# COMMAND ----------

df_tile5 = spark.sql("""
    SELECT
      WeatherCondition,
      DelayRatePct,
      AvgDelayMinutes
    FROM gold.weather_delay_impact
    ORDER BY DelayRatePct DESC
""")
display(df_tile5)

# COMMAND ----------

df_tile6 = spark.sql("""
    SELECT
      WeatherCondition,
      TotalEvents,
      AvgPrecipitationMm,
      AvgTemperatureC
    FROM gold.weather_delay_impact
    ORDER BY TotalEvents DESC
""")
display(df_tile6)