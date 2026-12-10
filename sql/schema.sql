PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS batches (
 id INTEGER PRIMARY KEY,
 source TEXT NOT NULL, sha256 TEXT NOT NULL, filename TEXT NOT NULL,
 row_count INTEGER NOT NULL, loaded_at TEXT NOT NULL,
 UNIQUE(source, sha256)
);
CREATE TABLE IF NOT EXISTS bronze (
 id INTEGER PRIMARY KEY, batch_id INTEGER NOT NULL REFERENCES batches(id),
 row_number INTEGER NOT NULL, payload TEXT NOT NULL,
 UNIQUE(batch_id,row_number)
);
CREATE TABLE IF NOT EXISTS silver_infra (
 cell_id TEXT PRIMARY KEY, region TEXT, city TEXT, technology TEXT,
 installation_date TEXT, equipment_type TEXT, vendor TEXT
);
CREATE TABLE IF NOT EXISTS silver_kpi (
 timestamp TEXT, tower_id TEXT, users_connected INTEGER, download_speed REAL,
 upload_speed REAL, latency REAL, weather TEXT, congestion INTEGER,
 PRIMARY KEY(tower_id,timestamp)
);
CREATE TABLE IF NOT EXISTS silver_events (
 event_id TEXT PRIMARY KEY, cell_id TEXT, event_timestamp TEXT, event_type TEXT,
 severity TEXT, description TEXT, resolution_status TEXT
);
CREATE TABLE IF NOT EXISTS quarantine (
 raw_id INTEGER PRIMARY KEY REFERENCES bronze(id), source TEXT NOT NULL,
 issues TEXT NOT NULL, payload TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS quality_monitor (
 source TEXT PRIMARY KEY, as_of TEXT, latest_timestamp TEXT, age_hours REAL, status TEXT
);
