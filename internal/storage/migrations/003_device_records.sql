CREATE TABLE device_state (
 device TEXT NOT NULL, script TEXT NOT NULL, progress INTEGER NOT NULL,
 name TEXT NOT NULL, value TEXT NOT NULL,
 PRIMARY KEY(device,script,progress,name)
) WITHOUT ROWID;
CREATE TABLE device_records (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 device TEXT NOT NULL, kind TEXT NOT NULL, identity TEXT,
 package_version TEXT NOT NULL, data_version INTEGER NOT NULL,
 collected_ms INTEGER NOT NULL, payload TEXT NOT NULL,
 UNIQUE(device,kind,identity)
);
CREATE INDEX device_record_page ON device_records(device,kind,id);
