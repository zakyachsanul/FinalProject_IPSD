# Time-Windowed Cloud Data Platform: ETL Gempa UTC

Final Project mata kuliah Infrastruktur dan Platform Sains Data.
Data gempa USGS diproses dengan PySpark di Google Colab, disimpan di Supabase PostgreSQL, dan ditampilkan lewat Streamlit.

## Anggota

| Nama | NIM | Peran |
|---|---|---|
| Zaky Achsanul Daffa | L200240130 | Peran 1: Ingestion & Time-Window. Notebook ETL_Gempa_UTC.ipynb; pipeline.py dari awal sampai get_spark() (window UTC, request API, chunking, pagination, flattening JSON)|
| Irsyad Azka Saputra | L200240136 | Peran 2: Spark & Warehouse. pipeline.py dari transform() sampai akhir (quality gate, feature engineering, UPSERT, audit); SQL; Supabase|
| Arya Ridwan Fauzi | L200240097 | Peran 3: Dashboard & Deployment. app.py, Streamlit Cloud|

**Dashboard:** (isi URL Streamlit Community Cloud)

## Alur

USGS API → `extract` → `flatten` → PySpark `transform` → Supabase → Streamlit

## Struktur repository

```
├── app.py              # dashboard Streamlit
├── pipeline.py         # pipeline ETL
├── requirements.txt    # dependensi dashboard
├── notebooks/ETL_Gempa_UTC.ipynb
└── sql/
    ├── schema.sql      # DDL tabel
    └── verify.sql      # query verifikasi
```

## Pipeline

- **Window UTC** `[start, end)`: awal termasuk, akhir tidak termasuk.
- **Ingestion:** dipecah per hari, pagination 5.000 event per halaman, maksimal 4 kali percobaan per request.
- **Duplikat:** untuk `event_id` yang sama, revisi terbaru yang disimpan.
- **Quarantine:** ID kosong, waktu tidak valid, di luar window, magnitudo di luar -2 sampai 10, koordinat tidak valid, atau kedalaman di luar -100 sampai 1000 km.
- **Kategori magnitudo:** Mikro (<3), Minor (3 - <4), Ringan (4 - <5), Sedang (5 - <6), Kuat (6 - <7), Besar (>=7).
- **Kategori kedalaman:** Dangkal (<70 km), Menengah (70 - <300 km), Dalam (>=300 km).
- **Load:** UPSERT berdasarkan `event_id`.

## Tabel

`fact_earthquake`, `rejected_events`, `summary_daily`, `summary_region`, `summary_magnitude`, `summary_depth`, `pipeline_run_audit`

## Cara menjalankan ETL

1. Jalankan `sql/schema.sql` di SQL Editor Supabase.
2. Buka notebook di Google Colab.
3. Isi Colab Secrets: `PG_HOST`, `PG_PORT`, `PG_DBNAME`, `PG_USER`, `PG_PASSWORD`. Gunakan kredensial Session Pooler.
4. Pilih **Runtime → Run all**.
5. Jalankan `sql/verify.sql` di Supabase. Query duplikat harus menghasilkan 0 baris.

Window yang diuji di notebook:

| Uji | Window (UTC) |
|---|---|
| Run utama dan re-run | 2026-12-01 sampai 2026-12-15 |
| Perluasan | 2026-12-01 sampai 2026-12-30 |

## link StreamLit
https://finalprojectipsd-fl6u44enkgsc8njruxx44e.streamlit.app/

## Keamanan

Password dan connection string tidak disimpan di repository, melainkan di Colab Secrets dan Streamlit Secrets.
