"""DAG ETL gempa. Pemilik: [ISI NAMA] / [ISI NIM] / Kelompok [ISI]."""
import json
import sys
from datetime import datetime
from pathlib import Path

from airflow.decorators import dag, task
from airflow.models.param import Param

HOME = Path.home() / "airflow"
sys.path.insert(0, str(HOME / "project"))
DATA = HOME / "data"


@dag(dag_id="quake_window_etl", schedule=None, start_date=datetime(2026, 12, 1), catchup=False,
     params={"start": Param("2026-12-01T00:00:00Z", type="string"),
             "end": Param("2026-12-12T00:00:00Z", type="string")})
def quake_window_etl():
    @task
    def cek_lingkungan():
        import os
        import psycopg2, pyspark, requests  # noqa: F401
        missing = [k for k in ("PG_HOST", "PG_USER", "PG_PASSWORD") if not os.environ.get(k)]
        if missing:
            raise ValueError(f"Variabel belum di-export: {missing}")

    @task
    def extract_half(part, params=None, run_id=None):
        import pipeline
        start, end = pipeline.parse_utc(params["start"]), pipeline.parse_utc(params["end"])
        middle = start + (end - start) / 2
        a, b = (start, middle) if part == 0 else (middle, end)
        DATA.mkdir(parents=True, exist_ok=True)
        path = DATA / f"{run_id.replace(':', '-')}_part{part}.json"
        path.write_text(json.dumps(pipeline.flatten(pipeline.extract(a.isoformat(), b.isoformat()))))
        return str(path)

    @task
    def merge_raw(first, second, run_id=None):
        rows = json.loads(Path(first).read_text()) + json.loads(Path(second).read_text())
        path = DATA / f"{run_id.replace(':', '-')}_raw.json"
        path.write_text(json.dumps(rows))
        return str(path)

    @task
    def transform_and_load(path, params=None):
        import pipeline
        result = pipeline.transform_and_load(json.loads(Path(path).read_text()),
                                             params["start"], params["end"])
        print(result)

    first = extract_half.override(task_id="extract_awal")(0)
    second = extract_half.override(task_id="extract_akhir")(1)
    cek_lingkungan() >> [first, second]
    transform_and_load(merge_raw(first, second))


quake_window_etl()
