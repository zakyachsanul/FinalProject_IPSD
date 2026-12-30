"""Pipeline ETL gempa USGS dengan window UTC [start, end)."""
import os
import time
import uuid
from datetime import datetime, timedelta, timezone

import requests

API_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
PAGE_SIZE = 5000
FIELDS = ["event_id", "time_ms", "updated_ms", "magnitude", "mag_type", "place", "longitude",
          "latitude", "depth_km", "tsunami", "alert", "event_type", "status", "significance"]
CLEAN_COLS = ["event_id", "event_time", "updated_at", "magnitude", "mag_type", "place", "region",
              "longitude", "latitude", "depth_km", "tsunami", "alert", "event_type", "status",
              "significance", "magnitude_category", "depth_category", "time_category"]


def parse_utc(text):
    value = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if value.tzinfo is None:
        raise ValueError(f"Waktu harus memuat zona UTC: {text}")
    return value.astimezone(timezone.utc)


def _get(params, retries=4, timeout=60):
    for attempt in range(1, retries + 1):
        try:
            response = requests.get(API_URL, params=params, timeout=timeout)
            response.raise_for_status()
            return response.json()
        except (requests.RequestException, ValueError):
            if attempt == retries:
                raise
            time.sleep(2 ** attempt)


def extract(start, end):
    """Ambil feature per hari, per halaman, sampai habis."""
    cursor, stop, features = parse_utc(start), parse_utc(end), []
    if cursor >= stop:
        raise ValueError("START harus lebih kecil dari END")
    while cursor < stop:
        upper, offset = min(cursor + timedelta(days=1), stop), 1
        while True:
            page = _get({"format": "geojson", "starttime": cursor.isoformat(),
                         "endtime": upper.isoformat(), "limit": PAGE_SIZE,
                         "offset": offset, "orderby": "time-asc"})["features"]
            features.extend(page)
            if len(page) < PAGE_SIZE:
                break
            offset += PAGE_SIZE
        cursor = upper
    return features


def flatten(features):
    """Ratakan GeoJSON; semua nilai menjadi string (None tetap None)."""
    rows = []
    for f in features:
        p = f.get("properties") or {}
        c = list((f.get("geometry") or {}).get("coordinates") or [])
        c += [None] * (3 - len(c))
        values = [f.get("id"), p.get("time"), p.get("updated"), p.get("mag"), p.get("magType"),
                  p.get("place"), c[0], c[1], c[2], p.get("tsunami"), p.get("alert"),
                  p.get("type"), p.get("status"), p.get("sig")]
        rows.append({k: None if v is None else str(v) for k, v in zip(FIELDS, values)})
    return rows


def get_spark():
    from pyspark.sql import SparkSession
    return (SparkSession.builder.master("local[*]").appName("gempa-utc")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "false")
            .config("spark.sql.shuffle.partitions", "8")
            .getOrCreate())
