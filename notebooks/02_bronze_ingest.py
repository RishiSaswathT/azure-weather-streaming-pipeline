# Databricks source
# MAGIC %md
# MAGIC # Bronze Layer - Raw Ingestion
# MAGIC Consumes raw weather JSON from Event Hub (via its Kafka-compatible endpoint,
# MAGIC since Event Hub's native Spark connector is only published for Scala 2.11/2.12
# MAGIC and this cluster runs Scala 2.13) and writes it untouched into a Delta table.
# MAGIC
# MAGIC Note: Event Hub's Kafka protocol endpoint requires the namespace to be on the
# MAGIC Standard tier or higher - the Basic tier does not support it.

# COMMAND ----------

from pyspark.sql.functions import col

# COMMAND ----------

connection_string = dbutils.secrets.get(scope="key-vault-scope", key="eventhub-connection-string")

# Namespace name includes a numeric suffix since the base name was already taken globally
eh_namespace = "weatherstreamingnamespace123"
bootstrap_servers = f"{eh_namespace}.servicebus.windows.net:9093"

kafka_options = {
    "kafka.bootstrap.servers": bootstrap_servers,
    "subscribe": "weatherstreamingeventhub",
    "kafka.sasl.mechanism": "PLAIN",
    "kafka.security.protocol": "SASL_SSL",
    "kafka.sasl.jaas.config": (
        'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
        f'username="$ConnectionString" password="{connection_string}";'
    ),
    "startingOffsets": "latest",
    "kafka.request.timeout.ms": "60000",
    "kafka.session.timeout.ms": "30000",
    "failOnDataLoss": "false"
}

# COMMAND ----------

raw_stream = (spark.readStream
    .format("kafka")
    .options(**kafka_options)
    .load())

# COMMAND ----------

bronze_df = raw_stream.select(
    col("value").cast("string").alias("raw_json"),
    col("timestamp").alias("event_time")
)

# COMMAND ----------

(bronze_df.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", "/Volumes/dbw_weather_streaming/default/checkpoints/bronze_weather")
    .table("dbw_weather_streaming.default.bronze_weather"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify data is landing
# MAGIC Run the cell below (in a separate execution, while the stream above stays running)
# MAGIC to confirm new rows are arriving.

# COMMAND ----------

display(spark.sql(
    "SELECT * FROM dbw_weather_streaming.default.bronze_weather "
    "ORDER BY event_time DESC LIMIT 10"
))
