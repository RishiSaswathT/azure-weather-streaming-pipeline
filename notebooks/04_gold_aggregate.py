# Databricks source
# MAGIC %md
# MAGIC # Gold Layer - Aggregated, Dashboard-Ready Tables
# MAGIC Unlike Bronze/Silver, Gold is batch aggregation rather than continuous streaming
# MAGIC (dashboards don't need per-second granularity). These cells overwrite each Gold
# MAGIC table on every run and can be scheduled independently of the streaming pipeline.
# MAGIC
# MAGIC Produces three tables consumed directly by the Power BI dashboard:
# MAGIC - `gold_current_snapshot` - the single latest reading
# MAGIC - `gold_hourly_avg` - hourly-averaged trend data
# MAGIC - `gold_daily_forecast` - flattened 3-day forecast

# COMMAND ----------

from pyspark.sql.functions import date_trunc, avg, max, min, col, explode_outer

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Table 1: Current Snapshot

# COMMAND ----------

current_df = (spark.table("dbw_weather_streaming.default.silver_weather")
    .orderBy(col("event_time").desc())
    .limit(1))

current_df.write.format("delta").mode("overwrite").saveAsTable(
    "dbw_weather_streaming.default.gold_current_snapshot"
)

# COMMAND ----------

display(spark.sql("SELECT * FROM dbw_weather_streaming.default.gold_current_snapshot"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Table 2: Hourly Averages (trend chart data)

# COMMAND ----------

hourly_df = (spark.table("dbw_weather_streaming.default.silver_weather")
    .groupBy(date_trunc("hour", "event_time").alias("hour"))
    .agg(
        avg("temp_c").alias("avg_temp_c"),
        avg("humidity").alias("avg_humidity"),
        avg("pm2_5").alias("avg_pm2_5"),
        avg("pm10").alias("avg_pm10"),
        max("temp_c").alias("max_temp_c"),
        min("temp_c").alias("min_temp_c")
    )
    .orderBy(col("hour").desc()))

hourly_df.write.format("delta").mode("overwrite").saveAsTable(
    "dbw_weather_streaming.default.gold_hourly_avg"
)

# COMMAND ----------

display(spark.sql("SELECT * FROM dbw_weather_streaming.default.gold_hourly_avg"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold Table 3: Daily Forecast (flattened, from latest reading)

# COMMAND ----------

forecast_df = (spark.table("dbw_weather_streaming.default.silver_weather")
    .orderBy(col("event_time").desc())
    .limit(1)
    .select(explode_outer("forecast_array").alias("day"))
    .select(
        col("day.date").alias("forecast_date"),
        col("day.maxtemp_c").alias("max_temp_c"),
        col("day.mintemp_c").alias("min_temp_c"),
        col("day.condition").alias("condition")
    ))

forecast_df.write.format("delta").mode("overwrite").saveAsTable(
    "dbw_weather_streaming.default.gold_daily_forecast"
)

# COMMAND ----------

display(spark.sql("SELECT * FROM dbw_weather_streaming.default.gold_daily_forecast"))
