package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

var ErrCheckpoint = errors.New("checkpoint changed")
var ErrIdentity = errors.New("record identity reused with different content")

type Scope struct{ Device, Script, Version string }
type RecordCommit struct {
	Identity       string
	Next, Expected any
}
type RecordFilter struct{ Cursor, FromMS, ToMS, Limit int64 }

const stateSQL = "SELECT value FROM device_state WHERE device=? AND script=? AND progress=? AND name=?"
const saveSQL = "INSERT INTO device_state VALUES(?,?,?,?,?) ON CONFLICT(device,script,progress,name) DO UPDATE SET value=excluded.value"

func (s *Storage) State(ctx context.Context, a Scope, key string, progress bool) (any, bool, error) {
	var raw string
	err := s.read.QueryRowContext(ctx, stateSQL, a.Device, a.Script, progress, key).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var v any
	err = json.Unmarshal([]byte(raw), &v)
	return v, true, err
}
func (s *Storage) SaveState(ctx context.Context, a Scope, key string, value any) error {
	raw, err := json.Marshal(value)
	if err != nil {
		return err
	}
	_, err = s.execWrite(ctx, false, saveSQL, a.Device, a.Script, false, key, string(raw))
	return err
}

func (s *Storage) Record(ctx context.Context, a Scope, kind string, data any, c *RecordCommit) error {
	if s.Degraded() {
		return errors.New("device records: storage degraded")
	}
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	tx, release, err := s.beginWrite(ctx, false)
	if err != nil {
		return err
	}
	defer release()
	var identity any
	if c != nil {
		if c.Next == nil {
			return errors.New("checkpoint required")
		}
		expected, err := json.Marshal(c.Expected)
		if err != nil {
			return err
		}
		old := "null"
		err = tx.QueryRowContext(ctx, stateSQL, a.Device, a.Script, true, kind).Scan(&old)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if old != string(expected) {
			return ErrCheckpoint
		}
		if c.Identity != "" {
			identity = c.Identity
		}
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO device_records(device,kind,identity,package_version,data_version,collected_ms,payload)
 VALUES(?,?,?,?,1,?,?) ON CONFLICT(device,kind,identity) DO NOTHING`, a.Device, kind, identity, a.Version, time.Now().UnixMilli(), string(payload))
	if err != nil {
		return err
	}
	count, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		var previous string
		if err = tx.QueryRowContext(ctx, "SELECT payload FROM device_records WHERE device=? AND kind=? AND identity=?", a.Device, kind, identity).Scan(&previous); err != nil {
			return err
		}
		if previous != string(payload) {
			return ErrIdentity
		}
	}
	if c != nil {
		next, err := json.Marshal(c.Next)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, saveSQL, a.Device, a.Script, true, kind, string(next)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Storage) RecordExists(ctx context.Context, device, kind, key string) (bool, error) {
	var ok bool
	err := s.read.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM device_records WHERE device=? AND kind=? AND identity=?)", device, kind, key).Scan(&ok)
	return ok, err
}

func (s *Storage) Records(ctx context.Context, device, kind string, f RecordFilter) ([]any, int64, error) {
	if f.Limit == 0 {
		f.Limit = 50
	}
	if f.Limit < 1 || f.Limit > 100 {
		return nil, 0, errors.New("limit must be 1..100")
	}
	rows, err := s.read.QueryContext(ctx, `SELECT id,identity,package_version,data_version,collected_ms,payload FROM device_records
 WHERE device=? AND kind=? AND id>? AND collected_ms>=? AND (?=0 OR collected_ms<?) ORDER BY id LIMIT ?`, device, kind, f.Cursor, f.FromMS, f.ToMS, f.ToMS, f.Limit+1)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var items []any
	var id, version, ms int64
	for rows.Next() {
		if int64(len(items)) == f.Limit {
			return items, id, nil
		}
		var identity sql.NullString
		var pkg, payload string
		if err = rows.Scan(&id, &identity, &pkg, &version, &ms, &payload); err != nil {
			return nil, 0, err
		}
		var v any
		if err = json.Unmarshal([]byte(payload), &v); err != nil {
			return nil, 0, err
		}
		item := map[string]any{"id": id, "device": device, "kind": kind, "package_version": pkg, "data_version": version, "collected_ms": ms, "data": v}
		if identity.Valid {
			item["unique_key"] = identity.String
		}
		items = append(items, item)
	}
	return items, 0, rows.Err()
}

// RecordQuota applies separately to each device of a given kind. Purging
// also removes identity evidence, but never deletes the progress namespace.
type RecordQuota struct {
	Age  time.Duration
	Rows int
}

func (s *Storage) pruneRecords(ctx context.Context, kind string, q RecordQuota, now time.Time) error {
	if q.Age <= 0 || q.Rows <= 0 {
		return errors.New("record quotas must be positive")
	}
	_, err := s.execWrite(ctx, false, `DELETE FROM device_records WHERE id IN (
 SELECT id FROM (SELECT id,collected_ms,row_number() OVER(PARTITION BY device ORDER BY id DESC) AS position
 FROM device_records WHERE kind=?) WHERE collected_ms<? OR position>?)`, kind, now.Add(-q.Age).UnixMilli(), q.Rows)
	return err
}
