package storage

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/EziosWJ/EdgeLink/internal/config"
	"time"
)

// Revision status values stored in config_revisions.status.
const (
	RevisionStatusActive     = "active"
	RevisionStatusSuperseded = "superseded"
	RevisionStatusFailed     = "failed"
)

var (
	// ErrRevisionConflict is returned when a draft save or publish is based on
	// a revision that is no longer active.
	ErrRevisionConflict = errors.New("storage: config draft base revision does not match the active revision")
	// ErrRevisionNotFound is returned when the requested revision does not exist.
	ErrRevisionNotFound = errors.New("storage: config revision not found")
)

// ConfigDraft is the single editable configuration draft kept in config_draft
// (id = 1). BaseRevision is the active revision the draft was edited from.
type ConfigDraft struct {
	SchemaVersion int
	BaseRevision  int64
	Payload       []byte
	UpdatedAt     time.Time
}

// ConfigRevision is one immutable snapshot in config_revisions. Payload is the
// exact JSON stored at publish time; status is one of active, superseded or failed.
type ConfigRevision struct {
	Revision      int64
	SchemaVersion int
	Payload       []byte
	Comment       string
	Status        string
	CreatedAt     time.Time
}

const revisionColumns = `revision, schema_version, payload_json, comment, status, created_at`

// GetDraft returns the current config draft. found is false before the first save.
func (s *Storage) GetDraft(ctx context.Context) (ConfigDraft, bool, error) {
	var (
		draft   ConfigDraft
		payload string
		updated int64
	)
	err := s.read.QueryRowContext(ctx, `SELECT schema_version, base_revision, payload_json, updated_at
		FROM config_draft WHERE id = 1`).Scan(&draft.SchemaVersion, &draft.BaseRevision, &payload, &updated)
	if errors.Is(err, sql.ErrNoRows) {
		return ConfigDraft{}, false, nil
	}
	if err != nil {
		return ConfigDraft{}, false, fmt.Errorf("storage: get config draft: %w", err)
	}
	draft.Payload = []byte(payload)
	draft.UpdatedAt = time.UnixMilli(updated).UTC()
	return draft, true, nil
}

// SaveDraft persists the single draft row. baseRevision must equal the current
// active revision (0 when no revision is active); otherwise ErrRevisionConflict
// is returned without touching the stored draft.
func (s *Storage) SaveDraft(ctx context.Context, schemaVersion int, baseRevision int64, payload []byte, updatedAt time.Time) error {
	if schemaVersion < 1 {
		return errors.New("storage: config schema version must be at least 1")
	}
	if len(bytes.TrimSpace(payload)) == 0 {
		return errors.New("storage: config payload is empty")
	}
	tx, endWrite, err := s.beginWrite(ctx, false)
	if err != nil {
		return fmt.Errorf("storage: begin config draft save: %w", err)
	}
	defer endWrite()

	var active int64
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(revision), 0) FROM config_revisions
		WHERE status = ?`, RevisionStatusActive).Scan(&active); err != nil {
		return fmt.Errorf("storage: load active config revision: %w", err)
	}
	if baseRevision != active {
		return ErrRevisionConflict
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO config_draft
		(id, schema_version, base_revision, payload_json, updated_at)
		VALUES (1, ?, ?, ?, ?)
		ON CONFLICT(id) DO UPDATE SET
			schema_version = excluded.schema_version,
			base_revision  = excluded.base_revision,
			payload_json   = excluded.payload_json,
			updated_at     = excluded.updated_at`,
		schemaVersion, baseRevision, string(payload), unixMillis(updatedAt)); err != nil {
		s.recordWriteError(err)
		return fmt.Errorf("storage: save config draft: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("storage: commit config draft save: %w", err)
	}
	return nil
}

// RefreshDraft updates the draft after publication if it has not changed in the meantime.
// A zero draft means no draft existed before publication.
func (s *Storage) RefreshDraft(ctx context.Context, draft ConfigDraft, schemaVersion int, revision int64, payload []byte, updatedAt time.Time) error {
	_, err := s.execWrite(ctx, true, `INSERT INTO config_draft (id, schema_version, base_revision, payload_json, updated_at)
		SELECT 1, ?, ?, ?, ? WHERE EXISTS (SELECT 1 FROM config_revisions WHERE revision = ? AND status = ?)
		ON CONFLICT(id) DO UPDATE SET schema_version = excluded.schema_version, base_revision = excluded.base_revision,
			payload_json = excluded.payload_json, updated_at = excluded.updated_at
		WHERE config_draft.base_revision = ? AND config_draft.updated_at = ? AND config_draft.payload_json = ?`,
		schemaVersion, revision, string(payload), unixMillis(updatedAt), revision, RevisionStatusActive,
		draft.BaseRevision, unixMillis(draft.UpdatedAt), string(draft.Payload))
	return err
}

// CreateRevision appends an immutable configuration snapshot and returns its
// auto-incremented revision number. Payload bytes are stored verbatim.
func (s *Storage) CreateRevision(ctx context.Context, schemaVersion int, payload []byte, comment, status string, createdAt time.Time) (int64, error) {
	if err := validateRevisionInput(schemaVersion, payload, status); err != nil {
		return 0, err
	}
	result, err := s.execWrite(ctx, true, `INSERT INTO config_revisions
		(schema_version, payload_json, comment, status, created_at)
		VALUES (?, ?, ?, ?, ?)`,
		schemaVersion, string(payload), comment, status, unixMillis(createdAt))
	if err != nil {
		s.recordWriteError(err)
		return 0, fmt.Errorf("storage: create config revision: %w", err)
	}
	revision, err := result.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("storage: create config revision: %w", err)
	}
	return revision, nil
}

// ActivateRevision atomically supersedes the current active revision(s) and
// marks the target revision active. Only the status column is updated.
func (s *Storage) ActivateRevision(ctx context.Context, revision int64) error {
	return s.ActivateMigratedRevision(ctx, revision, nil, nil)
}

// ActivateMigratedRevision binds schema changes and the active revision to a
// single SQLite commit. Readers see either the previous state or the new state.
func (s *Storage) ActivateMigratedRevision(ctx context.Context, revision int64, old, next *config.Bundle) error {
	tx, endWrite, err := s.beginWrite(ctx, true)
	if err != nil {
		return fmt.Errorf("storage: begin config revision activation: %w", err)
	}
	defer endWrite()

	if err = migrateDevices(ctx, tx, old, next); err != nil {
		return err
	}
	var exists int
	err = tx.QueryRowContext(ctx, `SELECT 1 FROM config_revisions WHERE revision = ?`, revision).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrRevisionNotFound
	}
	if err != nil {
		return fmt.Errorf("storage: load config revision: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE config_revisions SET status = ?
		WHERE status = ? AND revision <> ?`, RevisionStatusSuperseded, RevisionStatusActive, revision); err != nil {
		s.recordWriteError(err)
		return fmt.Errorf("storage: supersede config revisions: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE config_revisions SET status = ? WHERE revision = ?`,
		RevisionStatusActive, revision); err != nil {
		s.recordWriteError(err)
		return fmt.Errorf("storage: activate config revision: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("storage: commit config revision activation: %w", err)
	}
	return nil
}

// MarkRevisionFailed marks one revision as failed, typically after a rollback
// compensation. It returns ErrRevisionNotFound when the revision does not exist.
func (s *Storage) MarkRevisionFailed(ctx context.Context, revision int64) error {
	result, err := s.execWrite(ctx, true, `UPDATE config_revisions SET status = ? WHERE revision = ?`,
		RevisionStatusFailed, revision)
	if err != nil {
		s.recordWriteError(err)
		return fmt.Errorf("storage: mark config revision failed: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("storage: mark config revision failed: %w", err)
	}
	if affected == 0 {
		return ErrRevisionNotFound
	}
	return nil
}

// ActiveRevision returns the highest active revision, if any.
func (s *Storage) ActiveRevision(ctx context.Context) (ConfigRevision, bool, error) {
	return s.queryRevision(ctx, `WHERE status = ? ORDER BY revision DESC LIMIT 1`, RevisionStatusActive)
}

// GetRevision returns one revision by number, including its payload.
func (s *Storage) GetRevision(ctx context.Context, revision int64) (ConfigRevision, bool, error) {
	return s.queryRevision(ctx, `WHERE revision = ?`, revision)
}

// ListRevisions returns revisions newest first, limited to [1, 1000] rows
// (default 100). When beforeRevision is positive only older revisions are returned.
func (s *Storage) ListRevisions(ctx context.Context, limit int, beforeRevision int64) ([]ConfigRevision, bool, error) {
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	statement := `SELECT ` + revisionColumns + ` FROM config_revisions`
	var args []any
	if beforeRevision > 0 {
		statement += ` WHERE revision < ?`
		args = append(args, beforeRevision)
	}
	statement += ` ORDER BY revision DESC LIMIT ?`
	args = append(args, limit+1)

	rows, err := s.read.QueryContext(ctx, statement, args...)
	if err != nil {
		return nil, false, fmt.Errorf("storage: list config revisions: %w", err)
	}
	defer rows.Close()
	items := make([]ConfigRevision, 0, limit)
	for rows.Next() {
		revision, err := scanRevision(rows)
		if err != nil {
			return nil, false, fmt.Errorf("storage: list config revisions: %w", err)
		}
		items = append(items, revision)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("storage: list config revisions: %w", err)
	}
	hasMore := len(items) > limit
	if hasMore {
		items = items[:limit]
	}
	return items, hasMore, nil
}

// EnsureFirstRevision imports the -config bundle as revision 1 when the database
// has no active revision. It reports created=false when an active revision
// already exists. The check and insert share one write transaction, so it is
// safe against concurrent callers in a single process.
func (s *Storage) EnsureFirstRevision(ctx context.Context, schemaVersion int, payload []byte, comment string, createdAt time.Time) (int64, bool, error) {
	if err := validateRevisionInput(schemaVersion, payload, RevisionStatusActive); err != nil {
		return 0, false, err
	}
	tx, endWrite, err := s.beginWrite(ctx, true)
	if err != nil {
		return 0, false, fmt.Errorf("storage: begin first config revision: %w", err)
	}
	defer endWrite()

	var revision int64
	err = tx.QueryRowContext(ctx, `SELECT revision FROM config_revisions WHERE status = ?
		ORDER BY revision DESC LIMIT 1`, RevisionStatusActive).Scan(&revision)
	switch {
	case err == nil:
		return revision, false, nil
	case !errors.Is(err, sql.ErrNoRows):
		return 0, false, fmt.Errorf("storage: load active config revision: %w", err)
	}

	result, err := tx.ExecContext(ctx, `INSERT INTO config_revisions
		(schema_version, payload_json, comment, status, created_at)
		VALUES (?, ?, ?, ?, ?)`,
		schemaVersion, string(payload), comment, RevisionStatusActive, unixMillis(createdAt))
	if err != nil {
		s.recordWriteError(err)
		return 0, false, fmt.Errorf("storage: create first config revision: %w", err)
	}
	revision, err = result.LastInsertId()
	if err != nil {
		return 0, false, fmt.Errorf("storage: create first config revision: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return 0, false, fmt.Errorf("storage: commit first config revision: %w", err)
	}
	return revision, true, nil
}

func (s *Storage) queryRevision(ctx context.Context, where string, args ...any) (ConfigRevision, bool, error) {
	row := s.read.QueryRowContext(ctx, `SELECT `+revisionColumns+` FROM config_revisions `+where, args...)
	revision, err := scanRevision(row)
	if errors.Is(err, sql.ErrNoRows) {
		return ConfigRevision{}, false, nil
	}
	if err != nil {
		return ConfigRevision{}, false, fmt.Errorf("storage: query config revision: %w", err)
	}
	return revision, true, nil
}

func scanRevision(row rowScanner) (ConfigRevision, error) {
	var (
		revision ConfigRevision
		payload  string
		created  int64
	)
	if err := row.Scan(&revision.Revision, &revision.SchemaVersion, &payload, &revision.Comment,
		&revision.Status, &created); err != nil {
		return ConfigRevision{}, err
	}
	revision.Payload = []byte(payload)
	revision.CreatedAt = time.UnixMilli(created).UTC()
	return revision, nil
}

func validateRevisionInput(schemaVersion int, payload []byte, status string) error {
	if schemaVersion < 1 {
		return errors.New("storage: config schema version must be at least 1")
	}
	if len(bytes.TrimSpace(payload)) == 0 {
		return errors.New("storage: config payload is empty")
	}
	switch status {
	case RevisionStatusActive, RevisionStatusSuperseded, RevisionStatusFailed:
		return nil
	default:
		return fmt.Errorf("storage: invalid config revision status %q", status)
	}
}

func unixMillis(at time.Time) int64 {
	if at.IsZero() {
		return time.Now().UnixMilli()
	}
	return at.UnixMilli()
}

func migrateDevices(ctx context.Context, tx *sql.Tx, old, next *config.Bundle) error {
	if old == nil || next == nil {
		return nil
	}
	previous := map[string]config.DeviceInstance{}
	for _, d := range old.Devices {
		previous[d.ID] = d
	}
	for _, d := range next.Devices {
		before, exists := previous[d.ID]
		if !exists || before.StateVersion == d.StateVersion {
			continue
		}
		if before.PackageVersion == "" && d.StateVersion == 1 {
			continue
		}
		moves := d.StateRenames
		reverse := before.StateVersion == d.StateVersion+1
		if reverse {
			moves = before.StateRenames
		}
		if len(moves) == 0 || (!reverse && before.StateVersion+1 != d.StateVersion) {
			return fmt.Errorf("device %s: no migration for state %d to %d", d.ID, before.StateVersion, d.StateVersion)
		}
		for i := range moves {
			m := moves[i]
			if reverse {
				m = moves[len(moves)-1-i]
				m.From, m.To = m.To, m.From
			}
			if _, err := tx.ExecContext(ctx, "UPDATE device_state SET name=? WHERE device=? AND script=? AND progress=0 AND name=?", m.To, d.ID, m.Script, m.From); err != nil {
				return fmt.Errorf("device %s migration %s: %w", d.ID, m.From, err)
			}
		}
	}
	return nil
}
