# Weather Delay Watch

Weather Delay Watch is a serverless cloud application that tracks live weather conditions and FAA airport delay/event status for major U.S. airports. The project continuously collects timestamped airport data, stores it in DynamoDB, and exposes summaries and visualizations through a deployed Chalice API.

![Airport Delay Plot](assets/plot.png)




## Data Sources

This project uses two live public APIs:

- **Open-Meteo API** — provides airport weather data including temperature, precipitation, wind speed, humidity, pressure, cloud cover, and visibility.
- **FAA NAS Status API** — provides airport delay/event information from the FAA National Airspace System.

These sources were chosen because both weather and airport operational conditions change frequently over time, making them useful for continuous cloud-based monitoring.

## Sampling and Storage

The ingestion pipeline runs every 30 minutes using an EventBridge scheduled Lambda function:

```text
rate(30 minutes)
```

Each airport sample is stored in DynamoDB.

### DynamoDB Table

```text
weather-flight-delays
```

### Schema

- `airport` — partition key
- `timestamp` — sort key
- weather metrics (temperature, wind speed, humidity, etc.)
- `delay_status`
- `is_delayed`

Example item:

```json
{
  "airport": "ORD",
  "timestamp": "2026-05-06T23:46:00+00:00",
  "temperature_f": 54.1,
  "wind_speed_mph": 12.4,
  "cloud_cover": 80,
  "delay_status": "FAA delay or event listed",
  "is_delayed": true
}
```

## API Resources

### `GET /`

Returns project metadata and available API resources.

### `GET /current`

Returns the latest weather and delay summary for each tracked airport.

### `GET /trend`

Returns historical summary statistics using recent airport samples collected over time.

The endpoint summarizes:
- average wind speed
- average cloud cover
- percentage of delayed airport samples
- highest wind conditions observed
- highest weather severity observed
- sampled time window

### `GET /plot`

Generates a live airport visualization map, uploads it to S3, and returns the public image URL.

The map includes:
- airport locations
- weather severity
- FAA delay/event status
- refresh timestamps

