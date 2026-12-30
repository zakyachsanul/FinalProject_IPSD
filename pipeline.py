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

def transform(rows, start, end):
    """Kembalikan (clean, rejected, duplicate_count)."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, StructField, StructType
    from pyspark.sql.window import Window

    schema = StructType([StructField(n, StringType(), True) for n in FIELDS])
    df = get_spark().createDataFrame([tuple(r[n] for n in FIELDS) for r in rows], schema)

    # Duplikat: event_id sama, simpan revisi terbaru. Baris tanpa id tidak digabung.
    key = F.coalesce(F.col("event_id"), F.expr("uuid()"))
    df = df.withColumn("_key", key).localCheckpoint()
    order = Window.partitionBy("_key").orderBy(F.col("updated_ms").cast("long").desc_nulls_last())
    unique = df.withColumn("_rn", F.row_number().over(order)).filter("_rn = 1").drop("_rn", "_key")

    to_ts = lambda c: (F.col(c).cast("double") / 1000).cast("timestamp")
    typed = (unique
             .withColumn("event_time", to_ts("time_ms"))
             .withColumn("updated_at", to_ts("updated_ms"))
             .withColumn("magnitude", F.col("magnitude").cast("double"))
             .withColumn("longitude", F.col("longitude").cast("double"))
             .withColumn("latitude", F.col("latitude").cast("double"))
             .withColumn("depth_km", F.col("depth_km").cast("double"))
             .withColumn("tsunami", F.coalesce(F.col("tsunami").cast("int"), F.lit(0)))
             .withColumn("significance", F.col("significance").cast("int")))

    lo, hi = parse_utc(start).timestamp(), parse_utc(end).timestamp()
    seconds = F.col("event_time").cast("double")
    reason = (F.when(F.col("event_id").isNull(), "event_id kosong")
              .when(F.col("event_time").isNull(), "waktu kosong atau tidak valid")
              .when((seconds < lo) | (seconds >= hi), "di luar window")
              .when(F.col("magnitude").isNull() | ~F.col("magnitude").between(-2, 10),
                    "magnitudo kosong atau di luar rentang")
              .when(F.col("latitude").isNull() | ~F.col("latitude").between(-90, 90),
                    "latitude tidak valid")
              .when(F.col("longitude").isNull() | ~F.col("longitude").between(-180, 180),
                    "longitude tidak valid")
              .when(F.col("depth_km").isNull() | ~F.col("depth_km").between(-100, 1000),
                    "kedalaman tidak valid"))
    checked = typed.withColumn("reason", reason).cache()

    mag, depth, hour = F.col("magnitude"), F.col("depth_km"), F.hour("event_time")
    featured = (checked.filter(F.col("reason").isNull())
        .withColumn("magnitude_category",
                    F.when(mag < 3, "Mikro").when(mag < 4, "Minor").when(mag < 5, "Ringan")
                    .when(mag < 6, "Sedang").when(mag < 7, "Kuat").otherwise("Besar"))
        .withColumn("depth_category",
                    F.when(depth < 70, "Dangkal").when(depth < 300, "Menengah").otherwise("Dalam"))
        .withColumn("time_category",
                    F.when(hour < 6, "Dini hari").when(hour < 12, "Pagi")
                    .when(hour < 18, "Siang").otherwise("Malam"))
        .withColumn("region",
                    F.when(F.col("place").isNull(), "Tidak diketahui")
                    .otherwise(F.trim(F.element_at(F.split("place", ","), -1)))))

    stamp = lambda c: F.date_format(c, "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").alias(c)
    select = [stamp(c) if c in ("event_time", "updated_at") else F.col(c) for c in CLEAN_COLS]
    clean = [r.asDict() for r in featured.select(select).collect()]
    rejected = [r.asDict() for r in checked.filter(F.col("reason").isNotNull())
                .select(*FIELDS, "reason").collect()]
    checked.unpersist()
    return clean, rejected, len(rows) - len(clean) - len(rejected)


def connect():
    import psycopg2
    return psycopg2.connect(host=os.environ["PG_HOST"], port=os.environ.get("PG_PORT", "5432"),
                            dbname=os.environ.get("PG_DBNAME", "postgres"),
                            user=os.environ["PG_USER"], password=os.environ["PG_PASSWORD"],
                            sslmode=os.environ.get("PG_SSLMODE", "require"), connect_timeout=30)


SUMMARIES = {
    "summary_daily": ("event_date", "(event_time AT TIME ZONE 'UTC')::date"),
    "summary_region": ("region", "region"),
    "summary_magnitude": ("magnitude_category", "magnitude_category"),
    "summary_depth": ("depth_category", "depth_category"),
}


def load(run_id, clean, rejected):
    """Upsert fact, simpan rejected, hitung ulang summary dalam satu transaksi."""
    from psycopg2.extras import Json, execute_values
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            if clean:
                sets = ", ".join(f"{c} = EXCLUDED.{c}" for c in CLEAN_COLS[1:])
                execute_values(cur, f"""
                    INSERT INTO fact_earthquake AS f ({", ".join(CLEAN_COLS)}) VALUES %s
                    ON CONFLICT (event_id) DO UPDATE SET {sets}, loaded_at = now()
                    WHERE f.updated_at IS NULL OR EXCLUDED.updated_at >= f.updated_at""",
                    [tuple(r[c] for c in CLEAN_COLS) for r in clean], page_size=1000)
            if rejected:
                execute_values(cur, "INSERT INTO rejected_events (run_id, event_id, reason, payload) VALUES %s",
                               [(run_id, r["event_id"], r["reason"], Json(r)) for r in rejected])
            for table, (column, expr) in SUMMARIES.items():
                cur.execute(f"DELETE FROM {table}")
                cur.execute(f"""INSERT INTO {table} ({column}, event_count, avg_magnitude, max_magnitude, avg_depth_km)
                    SELECT {expr}, count(*), avg(magnitude), max(magnitude), avg(depth_km)
                    FROM fact_earthquake GROUP BY 1""")
    finally:
        conn.close()


def write_audit(record):
    conn = connect()
    try:
        with conn, conn.cursor() as cur:
            cols = ", ".join(record)
            marks = ", ".join(["%s"] * len(record))
            cur.execute(f"INSERT INTO pipeline_run_audit ({cols}) VALUES ({marks})", list(record.values()))
    finally:
        conn.close()


def transform_and_load(rows, start, end):
    began = time.time()
    record = {"run_id": str(uuid.uuid4()), "window_start": start, "window_end": end,
              "raw_count": len(rows), "clean_count": 0, "rejected_count": 0,
              "duplicate_count": 0, "status": "FAILED", "error_message": None}
    try:
        clean, rejected, duplicates = transform(rows, start, end)
        record.update(clean_count=len(clean), rejected_count=len(rejected), duplicate_count=duplicates)
        load(record["run_id"], clean, rejected)
        record["status"] = "SUCCESS"
    except Exception as exc:
        record["error_message"] = str(exc)[:1000]
        raise
    finally:
        record["duration_seconds"] = round(time.time() - began, 2)
        try:
            write_audit(record)
        except Exception as audit_error:
            print("Audit gagal ditulis:", audit_error)
    return record


def run_pipeline(start, end):
    try:
        rows = flatten(extract(start, end))
    except Exception as exc:
        write_audit({"run_id": str(uuid.uuid4()), "window_start": start, "window_end": end,
                     "status": "FAILED", "error_message": str(exc)[:1000]})
        raise
    return transform_and_load(rows, start, end)
