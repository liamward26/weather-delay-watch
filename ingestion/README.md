# Ingestion Pipeline

The ingestion pipeline is implemented in `weather-delay-watch-cloud/app.py`.

It uses Chalice's `@app.schedule("rate(30 minutes)")` decorator to run a scheduled Lambda function every 30 minutes. Each run fetches current weather data from Open-Meteo and FAA delay/event information from the FAA NAS Status API.

The ingestion function writes one timestamped record per airport to the DynamoDB table `weather-flight-delays`.

Primary storage schema:

- `airport` — partition key
- `timestamp` — sort key
- weather fields — temperature, wind speed, humidity, pressure, cloud cover, visibility
- `delay_status` — FAA status text
- `is_delayed` — boolean delay/event flag