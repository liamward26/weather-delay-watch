from chalice import Chalice
from boto3.dynamodb.conditions import Key
from datetime import datetime, timezone
from decimal import Decimal
import logging
import os
import tempfile
import xml.etree.ElementTree as ET

import boto3
import requests
from PIL import Image, ImageDraw, ImageFont

app = Chalice(app_name="weather-delay-watch")

logger = logging.getLogger()
logger.setLevel(logging.INFO)

TABLE_NAME = "weather-flight-delays"
BUCKET_NAME = "weather-delay-watch-plots-liam"
PLOT_KEY = "latest.png"

dynamodb = boto3.resource("dynamodb")
table = dynamodb.Table(TABLE_NAME)
s3 = boto3.client("s3")

WEATHER_URL = "https://api.open-meteo.com/v1/forecast"
FAA_URL = "https://nasstatus.faa.gov/api/airport-status-information"

AIRPORTS = {
    "DCA": {"name": "Reagan National", "lat": 38.8512, "lon": -77.0402},
    "IAD": {"name": "Dulles", "lat": 38.9531, "lon": -77.4565},
    "BWI": {"name": "Baltimore/Washington", "lat": 39.1774, "lon": -76.6684},
    "ATL": {"name": "Atlanta", "lat": 33.6407, "lon": -84.4277},
    "CLT": {"name": "Charlotte", "lat": 35.2144, "lon": -80.9473},
    "JFK": {"name": "JFK", "lat": 40.6413, "lon": -73.7781},
    "ORD": {"name": "Chicago O'Hare", "lat": 41.9742, "lon": -87.9073},
    "DFW": {"name": "Dallas/Fort Worth", "lat": 32.8998, "lon": -97.0403},
    "DEN": {"name": "Denver", "lat": 39.8561, "lon": -104.6737},
    "LAX": {"name": "Los Angeles", "lat": 33.9416, "lon": -118.4085},
}


def to_decimal(value):
    if value is None:
        return None
    return Decimal(str(value))


def to_float(value, default=0.0):
    if value is None:
        return default
    return float(value)


def fetch_weather(lat, lon):
    params = {
        "latitude": lat,
        "longitude": lon,
        "current": (
            "temperature_2m,"
            "precipitation,"
            "wind_speed_10m,"
            "relative_humidity_2m,"
            "surface_pressure,"
            "cloud_cover,"
            "visibility"
        ),
        "temperature_unit": "fahrenheit",
        "wind_speed_unit": "mph",
        "precipitation_unit": "inch",
        "timezone": "UTC",
    }

    response = requests.get(WEATHER_URL, params=params, timeout=10)
    response.raise_for_status()
    current = response.json()["current"]

    return {
        "temperature_f": current.get("temperature_2m"),
        "precipitation_in": current.get("precipitation"),
        "wind_speed_mph": current.get("wind_speed_10m"),
        "humidity": current.get("relative_humidity_2m"),
        "pressure": current.get("surface_pressure"),
        "cloud_cover": current.get("cloud_cover"),
        "visibility_m": current.get("visibility"),
    }


def fetch_faa_delays():
    delays = {airport: "No active delay" for airport in AIRPORTS}

    try:
        response = requests.get(FAA_URL, timeout=10)
        response.raise_for_status()

        root = ET.fromstring(response.text)
        text = " ".join(root.itertext()).upper()

        for airport in AIRPORTS:
            if airport in text and "DELAY" in text:
                delays[airport] = "FAA delay or event listed"

        return delays

    except Exception as e:
        logger.warning("Could not fetch FAA delay data: %s", e)
        return {airport: "FAA data unavailable" for airport in AIRPORTS}


@app.schedule("rate(30 minutes)")
def ingest(event):
    logger.info("Starting scheduled ingestion")

    timestamp = datetime.now(timezone.utc).isoformat()
    faa_delays = fetch_faa_delays()

    for code, info in AIRPORTS.items():
        try:
            weather = fetch_weather(info["lat"], info["lon"])
            delay_status = faa_delays.get(code, "No active delay")

            item = {
                "airport": code,
                "timestamp": timestamp,
                "airport_name": info["name"],
                "latitude": to_decimal(info["lat"]),
                "longitude": to_decimal(info["lon"]),
                "temperature_f": to_decimal(weather["temperature_f"]),
                "precipitation_in": to_decimal(weather["precipitation_in"]),
                "wind_speed_mph": to_decimal(weather["wind_speed_mph"]),
                "humidity": to_decimal(weather["humidity"]),
                "pressure": to_decimal(weather["pressure"]),
                "cloud_cover": to_decimal(weather["cloud_cover"]),
                "visibility_m": to_decimal(weather["visibility_m"]),
                "delay_status": delay_status,
                "is_delayed": delay_status != "No active delay",
            }

            table.put_item(Item=item)
            logger.info("Saved sample for %s", code)

        except Exception as e:
            logger.exception("Failed to process airport %s: %s", code, e)

    logger.info("Finished scheduled ingestion")


def query_latest_samples():
    rows = []

    for airport in AIRPORTS:
        try:
            response = table.query(
                KeyConditionExpression=Key("airport").eq(airport),
                ScanIndexForward=False,
                Limit=1,
            )

            items = response.get("Items", [])
            if items:
                rows.append(items[0])

        except Exception as e:
            logger.exception("Failed to query latest sample for %s: %s", airport, e)

    return rows

def query_recent_samples(limit_per_airport=10):
    rows = []

    for airport in AIRPORTS:
        try:
            response = table.query(
                KeyConditionExpression=Key("airport").eq(airport),
                ScanIndexForward=False,
                Limit=limit_per_airport,
            )

            rows.extend(response.get("Items", []))

        except Exception as e:
            logger.exception("Failed to query recent samples for %s: %s", airport, e)

    return rows

@app.route("/")
def index():
    return {
        "about": "Tracks weather conditions and FAA airport delay status over time for major US airports.",
        "resources": ["current", "trend", "plot"],
    }


@app.route("/current")
def current():
    rows = query_latest_samples()

    if not rows:
        return {"response": "No samples collected yet. Wait for the scheduled ingestion to run."}

    parts = []

    for row in rows:
        status = "delayed" if row.get("is_delayed") else "normal"
        parts.append(
            f"{row['airport']}: {status}, "
            f"{to_float(row.get('temperature_f')):.1f}°F, "
            f"wind {to_float(row.get('wind_speed_mph')):.1f} mph, "
            f"cloud cover {to_float(row.get('cloud_cover')):.0f}%"
        )

    return {"response": " | ".join(parts)}


@app.route("/trend")
def trend():
    rows = query_recent_samples(limit_per_airport=10)

    if not rows:
        return {"response": "No samples collected yet. Wait for the scheduled ingestion to run."}

    total_samples = len(rows)
    airports_seen = len(set(row["airport"] for row in rows))

    avg_wind = sum(to_float(row.get("wind_speed_mph")) for row in rows) / total_samples
    avg_cloud = sum(to_float(row.get("cloud_cover")) for row in rows) / total_samples

    delayed_samples = [row for row in rows if row.get("is_delayed")]
    delay_rate = len(delayed_samples) / total_samples * 100

    max_wind_row = max(rows, key=lambda row: to_float(row.get("wind_speed_mph")))
    max_severity_row = max(rows, key=severity_score)

    timestamps = sorted(row["timestamp"] for row in rows)
    first_time = timestamps[0][:16]
    last_time = timestamps[-1][:16]

    response = (
        f"Recent trend across {airports_seen} airports and {total_samples} samples "
        f"from {first_time} UTC to {last_time} UTC: "
        f"average wind speed was {avg_wind:.1f} mph, "
        f"average cloud cover was {avg_cloud:.0f}%, "
        f"and {delay_rate:.1f}% of airport samples had an FAA delay/event. "
        f"The highest wind sample was {to_float(max_wind_row.get('wind_speed_mph')):.1f} mph "
        f"at {max_wind_row['airport']}. "
        f"The highest weather severity sample was at {max_severity_row['airport']}."
    )

    return {"response": response}

def lonlat_to_pixel(lon, lat, width, height):
    min_lon, max_lon = -127, -65
    min_lat, max_lat = 23, 51

    x = int((lon - min_lon) / (max_lon - min_lon) * width) - 85
    y = int((max_lat - lat) / (max_lat - min_lat) * height) + 70

    return x, y


def severity_score(row):
    return (
        to_float(row.get("wind_speed_mph")) * 1.2
        + to_float(row.get("cloud_cover")) * 0.08
        + to_float(row.get("precipitation_in")) * 80
        + to_float(row.get("humidity")) * 0.05
    )


@app.route("/plot")
def plot():
    rows = query_latest_samples()

    if not rows:
        return {"response": "No plot available yet. Wait for scheduled ingestion to run."}

    latest_time = max(row["timestamp"] for row in rows)
    refresh_text = f"Last refreshed: {latest_time[:16]} UTC"
    delayed_airports = [row["airport"] for row in rows if row.get("is_delayed")]

    if delayed_airports:
        operational_text = "Active FAA delay/event detected at: " + ", ".join(delayed_airports)
    else:
        operational_text = f"All tracked airports operational as of {latest_time[:16]} UTC"

    map_path = os.path.join(
        os.path.dirname(__file__),
        "chalicelib",
        "assets",
        "us_map.png",
    )

    img = Image.open(map_path).convert("RGBA")
    width, height = img.size
    draw = ImageDraw.Draw(img)

    try:
        font_dir = os.path.join(
            os.path.dirname(__file__),
            "chalicelib",
            "assets",
            "fonts"
        )

        title_font = ImageFont.truetype(
            os.path.join(font_dir, "DejaVuSans-Bold.ttf"),
            72
        )
        subtitle_font = ImageFont.truetype(
            os.path.join(font_dir, "DejaVuSans.ttf"),
            45
        )
        label_font = ImageFont.truetype(
            os.path.join(font_dir, "DejaVuSans-Bold.ttf"),
            40
        )
        legend_font = ImageFont.truetype(
            os.path.join(font_dir, "DejaVuSans.ttf"),
            40
        )

    except Exception as e:
        logger.warning("Could not load custom fonts: %s", e)
        title_font = ImageFont.load_default()
        subtitle_font = ImageFont.load_default()
        label_font = ImageFont.load_default()
        legend_font = ImageFont.load_default()

    # Header
    header_h = 230
    draw.rectangle((0, 0, width, header_h), fill=(17, 17, 17, 235))

    title_color = (186, 104, 255)      # neon purple
    subtitle_color = (220, 220, 220)   # soft white
    info_color = (170, 170, 170)

    title_font = ImageFont.truetype(
        os.path.join(font_dir, "DejaVuSans-Bold.ttf"),
        64
    )

    subtitle_font = ImageFont.truetype(
        os.path.join(font_dir, "DejaVuSans.ttf"),
        30
    )

    small_font = ImageFont.truetype(
        os.path.join(font_dir, "DejaVuSans.ttf"),
        26
    )

    title = "US Airport Weather and Delay Map"

    subtitle = (
        "Marker size = weather severity | "
        "Green = normal | Red = FAA delay/event"
    )

    refresh_text = f"Last refreshed: {latest_time[:16]} UTC"

    title_box = draw.textbbox((0, 0), title, font=title_font)
    subtitle_box = draw.textbbox((0, 0), subtitle, font=subtitle_font)
    refresh_box = draw.textbbox((0, 0), refresh_text, font=small_font)
    status_box = draw.textbbox((0, 0), operational_text, font=small_font)

    # Title
    draw.text(
        ((width - (title_box[2] - title_box[0])) / 2, 18),
        title,
        fill=title_color,
        font=title_font,
    )

    # Subtitle
    draw.text(
        ((width - (subtitle_box[2] - subtitle_box[0])) / 2, 92),
        subtitle,
        fill=subtitle_color,
        font=subtitle_font,
    )

    # Refresh time
    draw.text(
        ((width - (refresh_box[2] - refresh_box[0])) / 2, 132),
        refresh_text,
        fill=info_color,
        font=small_font,
    )

    # FAA status
    draw.text(
        ((width - (status_box[2] - status_box[0])) / 2, 166),
        operational_text,
        fill=info_color,
        font=small_font,
    )

    # Small geographic shifts for crowded regions
    offsets = {
        "DCA": (-1.8, -0.8),
        "IAD": (-2.5, -0.6),
        "BWI": (-1.6, -0.2),
        "JFK": (-1.0, -0.2),
        "ATL": (-0.8, -0.4),
        "CLT": (-0.6, -0.2),
    }

    # Label placement
    label_offsets = {
        "DCA": (18, 8),
        "IAD": (-145, -28),
        "BWI": (18, -12),
        "JFK": (18, -10),
        "ORD": (16, -12),
        "ATL": (16, -12),
        "CLT": (16, -12),
        "DFW": (16, -12),
        "DEN": (16, -12),
        "LAX": (16, -12),
    }

    for row in rows:
        airport = row["airport"]

        lon = to_float(row.get("longitude"))
        lat = to_float(row.get("latitude"))

        if airport in offsets:
            lon += offsets[airport][0]
            lat += offsets[airport][1]

        x, y = lonlat_to_pixel(lon, lat, width, height)

        score = severity_score(row)
        radius = 2 * max(10, min(24, int(score * 0.75)))

        is_delayed = bool(row.get("is_delayed"))
        fill = (230, 57, 70, 200) if is_delayed else (49, 199, 90, 200)

        # Marker shadow
        draw.ellipse(
            (x - radius - 3, y - radius - 3, x + radius + 3, y + radius + 3),
            fill=(0, 0, 0, 130),
        )

        # Marker
        draw.ellipse(
            (x - radius, y - radius, x + radius, y + radius),
            fill=fill,
            outline="white",
            width=3,
        )

        dx, dy = label_offsets.get(airport, (18, -14))
        label_x = x + radius + dx
        label_y = y + dy

        # Label shadow
        draw.text((label_x + 2, label_y + 2), airport, fill="black", font=label_font)
        draw.text((label_x, label_y), airport, fill="white", font=label_font)

    # Legend
    legend_w = 330
    legend_h = 105
    legend_x = 30
    legend_y = height - legend_h - 30

    draw.rectangle(
        (legend_x, legend_y, legend_x + legend_w, legend_y + legend_h),
        fill=(17, 17, 17, 225),
        outline=(90, 90, 90),
        width=2,
    )

    draw.ellipse(
        (legend_x + 22, legend_y + 20, legend_x + 56, legend_y + 54),
        fill=(49, 199, 90),
        outline="white",
        width=3,
    )
    draw.text(
        (legend_x + 72, legend_y + 22),
        "Normal",
        fill="white",
        font=legend_font,
    )

    draw.ellipse(
        (legend_x + 22, legend_y + 62, legend_x + 56, legend_y + 96),
        fill=(230, 57, 70),
        outline="white",
        width=3,
    )
    draw.text(
        (legend_x + 72, legend_y + 64),
        "Delay/Event",
        fill="white",
        font=legend_font,
    )

    with tempfile.NamedTemporaryFile(suffix=".png") as tmp:
        img.convert("RGB").save(tmp.name, "PNG")

        s3.upload_file(
            tmp.name,
            BUCKET_NAME,
            PLOT_KEY,
            ExtraArgs={
                "ContentType": "image/png" 
            },
        )

    public_url = f"https://{BUCKET_NAME}.s3.amazonaws.com/{PLOT_KEY}"
    return {"response": public_url}