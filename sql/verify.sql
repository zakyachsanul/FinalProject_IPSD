-- 1. Duplikat (harus 0 baris)
SELECT event_id, count(*) FROM fact_earthquake GROUP BY event_id HAVING count(*) > 1;

-- 2. Jumlah baris dan rentang waktu
SELECT count(*), min(event_time), max(event_time) FROM fact_earthquake;

-- 3. Audit run; selisih harus 0
SELECT *, raw_count - clean_count - rejected_count - duplicate_count AS selisih
FROM pipeline_run_audit ORDER BY finished_at DESC;

-- 4. Alasan penolakan
SELECT reason, count(*) FROM rejected_events GROUP BY reason ORDER BY 2 DESC;

-- 5. Total summary harian harus sama dengan jumlah fact
SELECT (SELECT sum(event_count) FROM summary_daily) AS total_summary,
       (SELECT count(*) FROM fact_earthquake) AS total_fact;

-- 6. Bahan temuan laporan
SELECT depth_category, count(*), avg(magnitude) FROM fact_earthquake GROUP BY 1 ORDER BY 2 DESC;
