CREATE TABLE IF NOT EXISTS fact_earthquake (
    event_id TEXT PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ,
    magnitude DOUBLE PRECISION NOT NULL,
    mag_type TEXT,
    place TEXT,
    region TEXT NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    depth_km DOUBLE PRECISION NOT NULL,
    tsunami INTEGER NOT NULL DEFAULT 0,
    alert TEXT,
    event_type TEXT,
    status TEXT,
    significance INTEGER,
    magnitude_category TEXT NOT NULL,
    depth_category TEXT NOT NULL,
    time_category TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_fact_time ON fact_earthquake (event_time);

CREATE TABLE IF NOT EXISTS summary_daily (
    event_date DATE PRIMARY KEY,
    event_count BIGINT NOT NULL,
    avg_magnitude DOUBLE PRECISION,
    max_magnitude DOUBLE PRECISION,
    avg_depth_km DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS summary_region (
    region TEXT PRIMARY KEY,
    event_count BIGINT NOT NULL,
    avg_magnitude DOUBLE PRECISION,
    max_magnitude DOUBLE PRECISION,
    avg_depth_km DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS summary_magnitude (
    magnitude_category TEXT PRIMARY KEY,
    event_count BIGINT NOT NULL,
    avg_magnitude DOUBLE PRECISION,
    max_magnitude DOUBLE PRECISION,
    avg_depth_km DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS summary_depth (
    depth_category TEXT PRIMARY KEY,
    event_count BIGINT NOT NULL,
    avg_magnitude DOUBLE PRECISION,
    max_magnitude DOUBLE PRECISION,
    avg_depth_km DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS rejected_events (
    id BIGSERIAL PRIMARY KEY,
    run_id UUID NOT NULL,
    event_id TEXT,
    reason TEXT NOT NULL,
    payload JSONB,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS pipeline_run_audit (
    run_id UUID PRIMARY KEY,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    raw_count INTEGER,
    clean_count INTEGER,
    rejected_count INTEGER,
    duplicate_count INTEGER,
    duration_seconds DOUBLE PRECISION,
    status TEXT NOT NULL,
    error_message TEXT,
    finished_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Blokir akses lewat API publik Supabase; koneksi Postgres langsung tetap bisa.
ALTER TABLE fact_earthquake ENABLE ROW LEVEL SECURITY;
ALTER TABLE summary_daily ENABLE ROW LEVEL SECURITY;
ALTER TABLE summary_region ENABLE ROW LEVEL SECURITY;
ALTER TABLE summary_magnitude ENABLE ROW LEVEL SECURITY;
ALTER TABLE summary_depth ENABLE ROW LEVEL SECURITY;
ALTER TABLE rejected_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE pipeline_run_audit ENABLE ROW LEVEL SECURITY;
