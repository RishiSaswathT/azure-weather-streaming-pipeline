# Databricks source
# MAGIC %md
# MAGIC # Silver Layer - Parsed & Typed
# MAGIC Parses Bronze's raw JSON into typed, flattened columns. The ingestion notebook
# MAGIC already flattens most fields to the top level before sending to Event Hub, so
# MAGIC only `air_quality` (nested object) and `forecast` (array of objects) need real
# MAGIC nested parsing. `alerts` is kept as raw JSON text since WeatherAPI.com returns
# MAGIC an empty array for it most of the time and its field shape wasn't confirmed
# MAGIC from live data at the time this was written.

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, IntegerType, ArrayType
)
from pyspark.sql.functions import col, from_json, get_json_object

# COMMAND ----------

weather_schema = StructType([
    StructField("name", StringType()),
    StructField("region", StringType()),
    StructField("country", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("localtime", StringType()),
    StructField("temp_c", DoubleType()),
    StructField("is_day", IntegerType()),
    StructField("condition_text", StringType()),
    StructField("condition_icon", StringType()),
    StructField("wind_kph", DoubleType()),
    StructField("wind_degree", IntegerType()),
    StructField("wind_dir", StringType()),
    StructField("pressure_in", DoubleType()),
    StructField("precip_in", DoubleType()),
    StructField("humidity", IntegerType()),
    StructField("cloud", IntegerType()),
    StructField("feelslike_c", DoubleType()),
    StructField("uv", DoubleType()),
    StructField("air_quality", StructType([
        StructField("co", DoubleType()),
        StructField("no2", DoubleType()),
        StructField("o3", DoubleType()),
        StructField("so2", DoubleType()),
        StructField("pm2_5", DoubleType()),
        StructField("pm10", DoubleType()),
        StructField("us-epa-index", IntegerType()),
        StructField("gb-defra-index", IntegerType())
    ])),
    StructField("forecast", ArrayType(StructType([
        StructField("date", StringType()),
        StructField("maxtemp_c", DoubleType()),
        StructField("mintemp_c", DoubleType()),
        StructField("condition", StringType())
    ])))
])

# COMMAND ----------

bronze_stream = spark.readStream.table("dbw_weather_streaming.default.bronze_weather")

parsed = bronze_stream.withColumn("data", from_json(col("raw_json"), weather_schema))

silver_df = parsed.select(
    col("event_time"),
    col("data.name").alias("location_name"),
    col("data.region").alias("region"),
    col("data.country").alias("country"),
    col("data.lat").alias("lat"),
    col("data.lon").alias("lon"),
    col("data.localtime").alias("local_time"),
    col("data.temp_c").alias("temp_c"),
    col("data.condition_text").alias("condition"),
    col("data.humidity").alias("humidity"),
    col("data.wind_kph").alias("wind_kph"),
    col("data.uv").alias("uv"),
    col("data.air_quality.pm2_5").alias("pm2_5"),
    col("data.air_quality.pm10").alias("pm10"),
    col("data.air_quality.`us-epa-index`").alias("air_quality_index"),
    col("data.forecast").alias("forecast_array"),
    get_json_object(col("raw_json"), "$.alerts").alias("alerts_raw")
)

# COMMAND ----------

(silver_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "/Volumes/dbw_weather_streaming/default/checkpoints/silver_weather")
    .table("dbw_weather_streaming.default.silver_weather"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify data is landing

# COMMAND ----------

display(spark.sql(
    "SELECT * FROM dbw_weather_streaming.default.silver_weather "
    "ORDER BY event_time DESC LIMIT 10"
))
