# Databricks notebook source
# MAGIC %md
# MAGIC # Weather Data Ingestion → Event Hub
# MAGIC Fetches current weather, 3-day forecast, and alerts for Chennai from WeatherAPI.com
# MAGIC every 60 seconds via Spark Structured Streaming, and streams the flattened data to
# MAGIC Azure Event Hub.

# COMMAND ----------

import requests
import json
from azure.eventhub import EventHubProducerClient, EventData
from datetime import datetime

# COMMAND ----------

# Event Hub configuration - credentials pulled from Key Vault-backed secret scope
eventhub_connection_string = dbutils.secrets.get(scope="key-vault-scope", key="eventhub-connection-string")
EVENT_HUB_NAME = "weatherstreamingeventhub"

producer = EventHubProducerClient.from_connection_string(
    conn_str=eventhub_connection_string,
    eventhub_name=EVENT_HUB_NAME
)

# COMMAND ----------

def send_event(event):
    """Send a single JSON event to Event Hub."""
    event_data_batch = producer.create_batch()
    event_data_batch.add(EventData(json.dumps(event)))
    producer.send_batch(event_data_batch)


def handle_response(response):
    """Return parsed JSON on success, or an error string on failure."""
    if response.status_code == 200:
        return response.json()
    else:
        return f"Error: {response.status_code}, {response.text}"


def get_current_weather(base_url, api_key, location):
    current_weather_url = f"{base_url}/current.json"
    params = {'key': api_key, 'q': location, "aqi": 'yes'}
    response = requests.get(current_weather_url, params=params)
    return handle_response(response)


def get_forecast_weather(base_url, api_key, location, days):
    forecast_url = f"{base_url}/forecast.json"
    params = {"key": api_key, "q": location, "days": days}
    response = requests.get(forecast_url, params=params)
    return handle_response(response)


def get_alerts(base_url, api_key, location):
    alerts_url = f"{base_url}/alerts.json"
    params = {'key': api_key, 'q': location, "alerts": 'yes'}
    response = requests.get(alerts_url, params=params)
    return handle_response(response)

# COMMAND ----------

def flatten_data(current_weather, forecast_weather, alerts):
    """Flatten and merge current weather, forecast, and alerts into a single record."""
    location_data = current_weather.get("location", {})
    current = current_weather.get("current", {})
    condition = current.get("condition", {})
    air_quality = current.get("air_quality", {})
    forecast = forecast_weather.get("forecast", {}).get("forecastday", [])
    alert_list = alerts.get("alerts", {}).get("alert", [])

    flattened_data = {
        'name': location_data.get('name'),
        'region': location_data.get('region'),
        'country': location_data.get('country'),
        'lat': location_data.get('lat'),
        'lon': location_data.get('lon'),
        'localtime': location_data.get('localtime'),
        'temp_c': current.get('temp_c'),
        'is_day': current.get('is_day'),
        'condition_text': condition.get('text'),
        'condition_icon': condition.get('icon'),
        'wind_kph': current.get('wind_kph'),
        'wind_degree': current.get('wind_degree'),
        'wind_dir': current.get('wind_dir'),
        'pressure_in': current.get('pressure_in'),
        'precip_in': current.get('precip_in'),
        'humidity': current.get('humidity'),
        'cloud': current.get('cloud'),
        'feelslike_c': current.get('feelslike_c'),
        'uv': current.get('uv'),
        'air_quality': {
            'co': air_quality.get('co'),
            'no2': air_quality.get('no2'),
            'o3': air_quality.get('o3'),
            'so2': air_quality.get('so2'),
            'pm2_5': air_quality.get('pm2_5'),
            'pm10': air_quality.get('pm10'),
            'us-epa-index': air_quality.get('us-epa-index'),
            'gb-defra-index': air_quality.get('gb-defra-index')
        },
        'alerts': [
            {
                'headline': alert.get('headline'),
                'severity': alert.get('severity'),
                'description': alert.get('desc'),
                'instruction': alert.get('instruction')
            }
            for alert in alert_list
        ],
        'forecast': [
            {
                'date': day.get('date'),
                'maxtemp_c': day.get('day', {}).get('maxtemp_c'),
                'mintemp_c': day.get('day', {}).get('mintemp_c'),
                'condition': day.get('day', {}).get('condition', {}).get('text')
            }
            for day in forecast
        ]
    }
    return flattened_data


def fetch_weather_data():
    """Fetch current weather, forecast, and alerts for Chennai and merge into one record."""
    base_url = "http://api.weatherapi.com/v1/"
    location = "Chennai"
    weatherapikey = dbutils.secrets.get(scope="key-vault-scope", key="weatherstreamingapikey")

    current_weather = get_current_weather(base_url, weatherapikey, location)
    forecast_weather = get_forecast_weather(base_url, weatherapikey, location, 3)
    alerts = get_alerts(base_url, weatherapikey, location)

    return flatten_data(current_weather, forecast_weather, alerts)

# COMMAND ----------

def process_batch(batch_df, batch_id):
    """Called once per micro-batch by Structured Streaming. Fetches fresh weather
    data and sends it to Event Hub. The 60-second cadence is enforced by the
    streaming trigger below, not by application-level time tracking - this makes
    it resilient to job restarts (a naive Python-variable-based timer resets on
    every restart and causes duplicate/rapid sends)."""
    try:
        weather_data = fetch_weather_data()
        send_event(weather_data)
        print(f'Event Sent at {datetime.now()} (batch {batch_id})')
    except Exception as e:
        print(f"Error sending events in batch {batch_id}: {str(e)}")
        raise e

# COMMAND ----------

# Use Spark's built-in 'rate' source purely as a trigger mechanism - the actual
# cadence is controlled by .trigger(processingTime=...) below, not rowsPerSecond.
streaming_df = spark.readStream.format("rate").option("rowsPerSecond", 1).load()

query = streaming_df.writeStream \
    .trigger(processingTime="60 seconds") \
    .option("checkpointLocation", "/Volumes/dbw_weather_streaming/default/checkpoints/weather_streaming") \
    .foreachBatch(process_batch) \
    .start()

query.awaitTermination()

producer.close()
