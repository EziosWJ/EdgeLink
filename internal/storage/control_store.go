package storage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/control"
)

const executionColumns = `exec_id, idempotency_key, source, device_id, control_template_id,
	params_json, status, result, error_code, error_message, steps_json, cleanup_error,
	created_at, finished_at`

// AuditStore is the synchronous SQLite implementation of control.AuditStore.
// Every call commits before returning, so an accepted control is durable
// before any Modbus write is dispatched.
type AuditStore struct {
	storage *Storage
}

var _ control.AuditStore = (*AuditStore)(nil)

func NewAuditStore(storage *Storage) *AuditStore {
	return &AuditStore{storage: storage}
}

func (a *AuditStore) Create(record control.Execution) (control.Execution, bool, error) {
	params, err := encodeParams(record.ParamsJSON)
	if err != nil {
		return control.Execution{}, false, err
	}
	steps, err := encodeSteps(record.Steps)
	if err != nil {
		return control.Execution{}, false, err
	}
	var finished any
	if record.FinishedAt != nil {
		finished = record.FinishedAt.UnixMilli()
	}
	_, err = a.storage.execWrite(context.Background(), true, `INSERT INTO control_executions (
		exec_id, idempotency_key, source, device_id, control_template_id, params_json,
		status, result, error_code, error_message, steps_json, cleanup_error, created_at, finished_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		record.ExecID, nullableString(record.IdempotencyKey), record.Source, record.DeviceID,
		record.ControlTemplateID, params, string(record.Status), record.Result, record.ErrorCode,
		record.ErrorMessage, steps, record.CleanupError, record.CreatedAt.UnixMilli(), finished)
	if err != nil {
		a.storage.recordWriteError(err)
		if record.IdempotencyKey != "" && isUniqueError(err) {
			existing, found, lookupErr := a.ByIdempotencyKey(record.IdempotencyKey)
			if lookupErr == nil && found {
				return existing, false, nil
			}
		}
		return control.Execution{}, false, fmt.Errorf("storage: create control audit: %w", err)
	}
	return cloneExecution(record), true, nil
}

func (a *AuditStore) Update(record control.Execution) error {
	steps, err := encodeSteps(record.Steps)
	if err != nil {
		return err
	}
	var finished any
	if record.FinishedAt != nil {
		finished = record.FinishedAt.UnixMilli()
	}
	result, err := a.storage.execWrite(context.Background(), true, `UPDATE control_executions SET
		status = ?, result = ?, error_code = ?, error_message = ?, steps_json = ?,
		cleanup_error = ?, finished_at = ?
		WHERE exec_id = ? AND COALESCE(idempotency_key, '') = ?`,
		string(record.Status), record.Result, record.ErrorCode, record.ErrorMessage, steps,
		record.CleanupError, finished, record.ExecID, record.IdempotencyKey)
	if err != nil {
		a.storage.recordWriteError(err)
		return fmt.Errorf("storage: update control audit: %w", err)
	}
	affected, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("storage: update control audit: %w", err)
	}
	if affected == 0 {
		return errors.New("execution ID or idempotency key does not match")
	}
	return nil
}

func (a *AuditStore) ByIdempotencyKey(key string) (control.Execution, bool, error) {
	if key == "" {
		return control.Execution{}, false, nil
	}
	record, err := a.queryOne(`WHERE idempotency_key = ?`, key)
	if errors.Is(err, sql.ErrNoRows) {
		return control.Execution{}, false, nil
	}
	if err != nil {
		return control.Execution{}, false, err
	}
	return record, true, nil
}

func (a *AuditStore) Get(id string) (control.Execution, bool, error) {
	record, err := a.queryOne(`WHERE exec_id = ?`, id)
	if errors.Is(err, sql.ErrNoRows) {
		return control.Execution{}, false, nil
	}
	if err != nil {
		return control.Execution{}, false, err
	}
	return record, true, nil
}

func (a *AuditStore) List() ([]control.Execution, error) {
	rows, err := a.storage.read.QueryContext(context.Background(),
		`SELECT `+executionColumns+` FROM control_executions ORDER BY created_at DESC, rowid DESC`)
	if err != nil {
		return nil, fmt.Errorf("storage: list control audit: %w", err)
	}
	defer rows.Close()
	var records []control.Execution
	for rows.Next() {
		record, err := scanExecution(rows)
		if err != nil {
			return nil, err
		}
		records = append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("storage: list control audit: %w", err)
	}
	return records, nil
}

func (a *AuditStore) queryOne(where string, args ...any) (control.Execution, error) {
	row := a.storage.read.QueryRowContext(context.Background(),
		`SELECT `+executionColumns+` FROM control_executions `+where, args...)
	return scanExecution(row)
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanExecution(row rowScanner) (control.Execution, error) {
	var (
		record        control.Execution
		key           sql.NullString
		params, steps string
		status        string
		createdAt     int64
		finishedAt    sql.NullInt64
	)
	if err := row.Scan(&record.ExecID, &key, &record.Source, &record.DeviceID, &record.ControlTemplateID,
		&params, &status, &record.Result, &record.ErrorCode, &record.ErrorMessage, &steps,
		&record.CleanupError, &createdAt, &finishedAt); err != nil {
		return control.Execution{}, err
	}
	record.IdempotencyKey = key.String
	record.Status = control.Status(status)
	record.ParamsJSON = []byte(params)
	record.CreatedAt = time.UnixMilli(createdAt).UTC()
	if finishedAt.Valid {
		finished := time.UnixMilli(finishedAt.Int64).UTC()
		record.FinishedAt = &finished
	}
	if err := decodeSteps(steps, &record.Steps); err != nil {
		return control.Execution{}, err
	}
	return record, nil
}

func encodeParams(raw []byte) (string, error) {
	if len(bytes.TrimSpace(raw)) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return "{}", nil
	}
	return string(raw), nil
}

func encodeSteps(steps []control.StepResult) (string, error) {
	if steps == nil {
		steps = []control.StepResult{}
	}
	data, err := json.Marshal(steps)
	if err != nil {
		return "", fmt.Errorf("storage: encode control steps: %w", err)
	}
	return string(data), nil
}

func decodeSteps(raw string, steps *[]control.StepResult) error {
	if raw == "" {
		raw = "[]"
	}
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(steps); err != nil {
		return fmt.Errorf("storage: decode control steps: %w", err)
	}
	if *steps == nil {
		*steps = []control.StepResult{}
	}
	return nil
}

func nullableString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

func isUniqueError(err error) bool {
	return strings.Contains(strings.ToLower(err.Error()), "unique constraint")
}

func cloneExecution(record control.Execution) control.Execution {
	record.ParamsJSON = bytes.Clone(record.ParamsJSON)
	record.Steps = slices.Clone(record.Steps)
	for i := range record.Steps {
		record.Steps[i].ReadFields = slices.Clone(record.Steps[i].ReadFields)
	}
	if record.FinishedAt != nil {
		finished := *record.FinishedAt
		record.FinishedAt = &finished
	}
	return record
}
