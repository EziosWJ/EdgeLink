package storage

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

// BackupInfo summarizes one consistent offline snapshot.
type BackupInfo struct {
	Path           string
	SizeBytes      int64
	ActiveRevision int64
	Revisions      int64
	Audits         int64
	Faults         int64
}

// Backup writes a consistent snapshot of dbPath to outPath using SQLite
// VACUUM INTO. The source may be a live WAL database; the target is a
// self-contained database file that can be started directly with OpenPath.
func Backup(ctx context.Context, dbPath, outPath string) (BackupInfo, error) {
	if dbPath == "" {
		return BackupInfo{}, errors.New("storage: source database path is required")
	}
	if outPath == "" {
		return BackupInfo{}, errors.New("storage: backup output path is required")
	}
	if absDB, absOut := filepath.Clean(dbPath), filepath.Clean(outPath); absDB == absOut {
		return BackupInfo{}, errors.New("storage: backup output must differ from the source database")
	}
	info, err := os.Stat(dbPath)
	if err != nil {
		return BackupInfo{}, fmt.Errorf("storage: source database: %w", err)
	}
	if info.IsDir() {
		return BackupInfo{}, fmt.Errorf("storage: source %q is a directory", dbPath)
	}
	if _, err := os.Stat(outPath); err == nil {
		return BackupInfo{}, fmt.Errorf("storage: backup output %q already exists", outPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return BackupInfo{}, fmt.Errorf("storage: inspect backup output: %w", err)
	}
	if dir := filepath.Dir(outPath); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return BackupInfo{}, fmt.Errorf("storage: create backup directory: %w", err)
		}
	}

	// VACUUM INTO does not modify the source, but SQLite still rejects it on a
	// query_only connection. Open the source read-write without migrations.
	source, err := sql.Open("sqlite", dsn(dbPath, false))
	if err != nil {
		return BackupInfo{}, fmt.Errorf("storage: open source database: %w", err)
	}
	defer source.Close()
	source.SetMaxOpenConns(1)
	if err := source.PingContext(ctx); err != nil {
		return BackupInfo{}, fmt.Errorf("storage: open source database: %w", err)
	}

	before, err := snapshotCounts(ctx, source)
	if err != nil {
		return BackupInfo{}, err
	}
	if _, err := source.ExecContext(ctx, "VACUUM INTO ?", outPath); err != nil {
		return BackupInfo{}, fmt.Errorf("storage: vacuum into backup: %w", err)
	}

	target, err := sql.Open("sqlite", readOnlyDSN(outPath))
	if err != nil {
		return BackupInfo{}, fmt.Errorf("storage: open backup: %w", err)
	}
	defer target.Close()
	target.SetMaxOpenConns(1)

	var integrity string
	if err := target.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&integrity); err != nil {
		return BackupInfo{}, fmt.Errorf("storage: verify backup integrity: %w", err)
	}
	if integrity != "ok" {
		return BackupInfo{}, fmt.Errorf("storage: backup integrity check failed: %s", integrity)
	}
	after, err := snapshotCounts(ctx, target)
	if err != nil {
		return BackupInfo{}, err
	}
	// The source keeps running while the backup is written, so append-only
	// tables may gain rows. A snapshot can never contain fewer rows.
	if after.revisions < before.revisions || after.audits < before.audits || after.faults < before.faults {
		return BackupInfo{}, fmt.Errorf("storage: backup row counts regressed: before=%+v after=%+v", before, after)
	}
	if err := verifyBackupActive(ctx, target, before.activeRevision); err != nil {
		return BackupInfo{}, err
	}

	fileInfo, err := os.Stat(outPath)
	if err != nil {
		return BackupInfo{}, fmt.Errorf("storage: inspect backup: %w", err)
	}
	return BackupInfo{
		Path: outPath, SizeBytes: fileInfo.Size(), ActiveRevision: after.activeRevision,
		Revisions: after.revisions, Audits: after.audits, Faults: after.faults,
	}, nil
}

type counts struct {
	activeRevision int64
	revisions      int64
	audits         int64
	faults         int64
}

func snapshotCounts(ctx context.Context, db *sql.DB) (counts, error) {
	var result counts
	row := db.QueryRowContext(ctx, `SELECT COALESCE(MAX(revision), 0) FROM config_revisions WHERE status = ?`,
		RevisionStatusActive)
	if err := row.Scan(&result.activeRevision); err != nil {
		return counts{}, fmt.Errorf("storage: read active revision: %w", err)
	}
	for _, table := range []struct {
		name   string
		target *int64
	}{
		{"config_revisions", &result.revisions},
		{"control_executions", &result.audits},
		{"fault_events", &result.faults},
	} {
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table.name).Scan(table.target); err != nil {
			return counts{}, fmt.Errorf("storage: count %s: %w", table.name, err)
		}
	}
	return result, nil
}

// verifyBackupActive checks the snapshot itself. Comparing against the live
// source after VACUUM INTO would race with a concurrent publish: the source
// may legitimately advance while the snapshot keeps the revision that was
// active when it was taken.
func verifyBackupActive(ctx context.Context, target *sql.DB, activeBefore int64) error {
	var (
		revision int64
		payload  string
	)
	err := target.QueryRowContext(ctx, `SELECT revision, payload_json FROM config_revisions WHERE status = ?
		ORDER BY revision DESC LIMIT 1`, RevisionStatusActive).Scan(&revision, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		if activeBefore != 0 {
			return errors.New("storage: backup is missing the active configuration revision")
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("storage: read backup active revision: %w", err)
	}
	if len(bytes.TrimSpace([]byte(payload))) == 0 {
		return fmt.Errorf("storage: backup active revision %d has an empty payload", revision)
	}
	return nil
}

// ReadRevisionFile opens an EdgeLink database without migrating or writing it
// and returns one revision. A revision of 0 selects the active revision.
func ReadRevisionFile(ctx context.Context, dbPath string, revision int64) (ConfigRevision, bool, error) {
	if dbPath == "" {
		return ConfigRevision{}, false, errors.New("storage: database path is required")
	}
	if info, err := os.Stat(dbPath); err != nil {
		return ConfigRevision{}, false, fmt.Errorf("storage: open database: %w", err)
	} else if info.IsDir() {
		return ConfigRevision{}, false, fmt.Errorf("storage: %q is a directory", dbPath)
	}
	db, err := sql.Open("sqlite", readOnlyDSN(dbPath))
	if err != nil {
		return ConfigRevision{}, false, fmt.Errorf("storage: open database: %w", err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	var (
		record  ConfigRevision
		payload string
		created int64
	)
	query := `SELECT ` + revisionColumns + ` FROM config_revisions WHERE revision = ?`
	args := []any{revision}
	if revision == 0 {
		query = `SELECT ` + revisionColumns + ` FROM config_revisions WHERE status = ?
			ORDER BY revision DESC LIMIT 1`
		args = []any{RevisionStatusActive}
	}
	err = db.QueryRowContext(ctx, query, args...).Scan(&record.Revision, &record.SchemaVersion,
		&payload, &record.Comment, &record.Status, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return ConfigRevision{}, false, nil
	}
	if err != nil {
		return ConfigRevision{}, false, fmt.Errorf("storage: read configuration revision: %w", err)
	}
	record.Payload = []byte(payload)
	record.CreatedAt = time.UnixMilli(created).UTC()
	return record, true, nil
}

func readOnlyDSN(path string) string {
	u := url.URL{Scheme: "file", Path: path}
	q := u.Query()
	q.Set("mode", "ro")
	q.Add("_pragma", "busy_timeout(5000)")
	q.Add("_pragma", "query_only(1)")
	u.RawQuery = q.Encode()
	return u.String()
}
