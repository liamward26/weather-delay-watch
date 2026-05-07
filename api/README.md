# Integration API

The integration API is implemented in `weather-delay-watch-cloud/app.py`.

It uses Chalice routes to expose the collected airport weather and delay data through API Gateway and Lambda.

Available resources:

- `GET /` — returns project metadata and available resources
- `GET /current` — returns the most recent weather and delay status for each tracked airport
- `GET /trend` — returns recent historical summary statistics across stored airport samples
- `GET /plot` — generates a PNG airport status map, uploads it to S3, and returns the public image URL

All non-root resources return a JSON object with a single `response` key, matching the course Discord bot API contract.