# Real-Time Weather Data Pipeline on Azure Databricks

A real-time streaming data engineering pipeline that ingests live weather data for
Chennai, India, and processes it through a medallion (Bronze/Silver/Gold) architecture
on Azure Databricks and Delta Lake, with a Power BI dashboard on top. Along the way
this involved diagnosing and fixing a genuine Scala version mismatch between the
Databricks Runtime and a legacy connector, an Event Hub tier restriction, and a
subtle streaming-timer bug that caused runaway ingestion under job restarts.

## Architecture

```
WeatherAPI.com  →  Databricks (Structured Streaming, fetch every 60s)
                →  Azure Event Hub (Kafka-compatible endpoint, Standard tier)
                →  Databricks Structured Streaming (Bronze: raw JSON → Delta)
                →  Databricks Structured Streaming (Silver: parsed/typed → Delta)
                →  Databricks batch job (Gold: aggregated tables → Delta)
                →  Power BI Desktop (Import mode, via Databricks SQL Warehouse)
```

Orchestration: a single Databricks Job (`weather-streaming-pipeline`) runs the
ingestion, Bronze, and Silver notebooks as three independent, continuously-triggered
tasks on one cluster, with automatic retry-on-failure and email alerting.

## What each layer does

- **Ingestion** (`01_ingestion.py`) — fetches current weather, 3-day forecast, and
  alerts from WeatherAPI.com for Chennai every 60 seconds, flattens the response,
  and streams it to Event Hub.
- **Bronze** (`02_bronze_ingest.py`) — consumes raw JSON from Event Hub via its
  Kafka endpoint and lands it untouched in a Delta table.
- **Silver** (`03_silver_transform.py`) — parses Bronze's JSON into typed, queryable
  columns (temperature, condition, air quality, forecast array, etc).
- **Gold** (`04_gold_aggregate.py`) — batch job producing three dashboard-ready
  tables: a current-conditions snapshot, hourly averages for trend charts, and a
  flattened 3-day forecast.
- **SQL Alert** (`active_weather_alerts_query.sql`) — checked every 5 minutes;
  emails a notification if any active weather alerts are present.

## A few things that went wrong (and how they were fixed)

1. **Scala version mismatch.** The Event Hubs Spark connector
   (`azure-eventhubs-spark_2.12`) failed with `NoClassDefFoundError: scala/Serializable`
   since the cluster's runtime uses Scala 2.13, for which no build of that connector
   exists. Fixed by switching to Event Hub's Kafka-compatible endpoint and Spark's
   built-in Kafka connector instead.

2. **Event Hub tier restriction.** The Kafka protocol endpoint requires Event Hub
   Standard tier or higher — not Basic, the default. Fixed with an in-place tier
   upgrade.

3. **Shared Access Policy missing Listen permission.** A `Send`-only policy caused a
   `TimeoutException` on the consumer side, since Bronze's ingestion requires
   `Listen`.

4. **A streaming-timer bug causing runaway ingestion.** A plain Python variable
   tracked "has 60 seconds passed," which reset on every process restart and caused
   an extra send each time — compounding into near-1-second ingestion under load.
   Fixed by replacing it with Spark's own `.trigger(processingTime="60 seconds")`,
   which is enforced by the streaming engine and survives restarts.

## Dashboard

Power BI Desktop, connected via Import mode to a Databricks SQL Warehouse.

![Dashboard](screenshots/dashboard.png)

Visuals include: current-conditions multi-row card, hourly temperature and air
quality trend charts, a 3-day forecast table and range chart, and gauges for
humidity and wind speed.

## Pipeline in action

![Pipeline runs](screenshots/pipeline-runs1.png)
![Pipeline runs](screenshots/pipeline-runs2.png)

![Gold table - hourly averages](screenshots/gold-tables1.png)
![Gold table - daily forecast](screenshots/gold-tables2.png)
![Gold table - current snapshot](screenshots/gold-tables3.png)

## Tech stack

Azure Databricks · Delta Lake · Spark Structured Streaming · Azure Event Hub ·
Azure Key Vault · Databricks Workflows · Databricks SQL (Warehouses & Alerts) ·
Power BI Desktop · WeatherAPI.com

## Notes

This project was built on an Azure free-trial subscription for learning/portfolio
purposes, so the pipeline is not continuously hosted — screenshots and the
notebook/query source in this repo serve as the record of the working system.
