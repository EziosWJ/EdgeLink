package storage

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// ForwardMessage is one persisted row of the per-target forward queue.
type ForwardMessage struct {
	ID           int64
	TargetID     string
	MsgID        string
	CreatedAt    time.Time
	Payload      []byte
	PayloadBytes int64
	Attempts     int
	NextRetryAt  time.Time
	LastError    string
}

// EnqueueForward persists one payload for a target. The payload is copied so
// the caller may reuse its buffer immediately after the call returns.
func (s *Storage) EnqueueForward(ctx context.Context, targetID, msgID string, payload []byte, at time.Time) (int64, error) {
	if at.IsZero() {
		at = time.Now()
	}
	data := bytes.Clone(payload)
	result, err := s.write.ExecContext(ctx, `INSERT INTO forward_queue
		(target_id, msg_id, created_at, payload, payload_bytes, attempts, next_retry_at, last_error)
		VALUES (?, ?, ?, ?, ?, 0, ?, '')`,
		targetID, msgID, at.UnixMilli(), data, len(data), at.UnixMilli())
	if err != nil {
		s.recordWriteError(err)
		return 0, fmt.Errorf("storage: enqueue forward message: %w", err)
	}
	id, err := result.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("storage: enqueue forward message: %w", err)
	}
	return id, nil
}

// FetchForward returns due messages for one target in FIFO order. Each returned
// payload is a fresh copy owned by the caller.
func (s *Storage) FetchForward(ctx context.Context, targetID string, now time.Time, limit int) ([]ForwardMessage, error) {
	rows, err := s.read.QueryContext(ctx, `SELECT id, target_id, msg_id, created_at, payload,
		payload_bytes, attempts, next_retry_at, last_error
		FROM forward_queue
		WHERE target_id = ? AND next_retry_at <= ?
		ORDER BY id ASC LIMIT ?`, targetID, now.UnixMilli(), limit)
	if err != nil {
		return nil, fmt.Errorf("storage: fetch forward queue: %w", err)
	}
	defer rows.Close()
	var messages []ForwardMessage
	for rows.Next() {
		var (
			message     ForwardMessage
			createdAt   int64
			nextRetryAt int64
			payload     []byte
		)
		if err := rows.Scan(&message.ID, &message.TargetID, &message.MsgID, &createdAt, &payload,
			&message.PayloadBytes, &message.Attempts, &nextRetryAt, &message.LastError); err != nil {
			return nil, fmt.Errorf("storage: fetch forward queue: %w", err)
		}
		message.CreatedAt = time.UnixMilli(createdAt).UTC()
		message.NextRetryAt = time.UnixMilli(nextRetryAt).UTC()
		message.Payload = bytes.Clone(payload)
		messages = append(messages, message)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("storage: fetch forward queue: %w", err)
	}
	return messages, nil
}

// AckForward deletes one acknowledged message. Deleting an already-acked
// message is not an error.
func (s *Storage) AckForward(ctx context.Context, id int64) error {
	if _, err := s.write.ExecContext(ctx, `DELETE FROM forward_queue WHERE id = ?`, id); err != nil {
		s.recordWriteError(err)
		return fmt.Errorf("storage: ack forward message: %w", err)
	}
	return nil
}

// RetryForward records a failed attempt and schedules the next delivery.
func (s *Storage) RetryForward(ctx context.Context, id int64, attempts int, nextRetryAt time.Time, lastError string) error {
	if _, err := s.write.ExecContext(ctx, `UPDATE forward_queue
		SET attempts = ?, next_retry_at = ?, last_error = ?
		WHERE id = ?`, attempts, nextRetryAt.UnixMilli(), lastError, id); err != nil {
		s.recordWriteError(err)
		return fmt.Errorf("storage: retry forward message: %w", err)
	}
	return nil
}

// ForwardBacklog counts every pending message across all targets.
func (s *Storage) ForwardBacklog(ctx context.Context) (int64, error) {
	var count int64
	if err := s.read.QueryRowContext(ctx, `SELECT COUNT(*) FROM forward_queue`).Scan(&count); err != nil {
		return 0, fmt.Errorf("storage: forward backlog: %w", err)
	}
	return count, nil
}

// ForwardTargetBacklog counts pending messages for one target.
func (s *Storage) ForwardTargetBacklog(ctx context.Context, targetID string) (int64, error) {
	var count int64
	if err := s.read.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM forward_queue WHERE target_id = ?`, targetID).Scan(&count); err != nil {
		return 0, fmt.Errorf("storage: forward target backlog: %w", err)
	}
	return count, nil
}

// EnforceForwardQuota trims one target's queue by item count and payload
// bytes, then trims the global queue to globalMaxBytes. Oldest rows (lowest
// id) are deleted first. A non-positive limit disables that quota. The number
// of evicted rows is added to the process-lifetime counter returned by
// ForwardEvicted.
func (s *Storage) EnforceForwardQuota(ctx context.Context, targetID string, maxItems int, maxBytes int64, globalMaxBytes int64) (int, error) {
	tx, err := s.write.BeginTx(ctx, nil)
	if err != nil {
		s.recordWriteError(err)
		return 0, fmt.Errorf("storage: begin forward quota: %w", err)
	}
	evicted := 0
	targetEvicted, err := enforceForwardQuota(ctx, tx, targetID, true, maxItems, maxBytes)
	if err != nil {
		_ = tx.Rollback()
		s.recordWriteError(err)
		return 0, err
	}
	evicted += targetEvicted
	globalEvicted, err := enforceForwardQuota(ctx, tx, "", false, 0, globalMaxBytes)
	if err != nil {
		_ = tx.Rollback()
		s.recordWriteError(err)
		return 0, err
	}
	evicted += globalEvicted
	if err := tx.Commit(); err != nil {
		s.recordWriteError(err)
		return 0, fmt.Errorf("storage: commit forward quota: %w", err)
	}
	if evicted > 0 {
		s.forwardEvicted.Add(uint64(evicted))
	}
	return evicted, nil
}

// ForwardEvicted reports how many queue rows have been removed by quota
// enforcement over the lifetime of this Storage instance.
func (s *Storage) ForwardEvicted() uint64 { return s.forwardEvicted.Load() }

// enforceForwardQuota applies the item and byte limits inside an existing
// transaction. perTarget selects between one target's rows and every row.
func enforceForwardQuota(ctx context.Context, tx *sql.Tx, targetID string, perTarget bool, maxItems int, maxBytes int64) (int, error) {
	where, args := forwardWhere(targetID, perTarget)
	evicted := 0
	if perTarget && maxItems > 0 {
		var count int64
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM forward_queue`+where, args...).Scan(&count); err != nil {
			return 0, fmt.Errorf("storage: count forward queue: %w", err)
		}
		if count > int64(maxItems) {
			remove := count - int64(maxItems)
			result, err := tx.ExecContext(ctx, `DELETE FROM forward_queue WHERE id IN (
				SELECT id FROM forward_queue`+where+` ORDER BY id ASC LIMIT ?)`,
				append(append([]any{}, args...), remove)...)
			if err != nil {
				return 0, fmt.Errorf("storage: trim forward queue items: %w", err)
			}
			deleted, err := result.RowsAffected()
			if err != nil {
				return 0, fmt.Errorf("storage: trim forward queue items: %w", err)
			}
			evicted += int(deleted)
		}
	}
	if maxBytes > 0 {
		var total int64
		if err := tx.QueryRowContext(ctx,
			`SELECT COALESCE(SUM(payload_bytes), 0) FROM forward_queue`+where, args...).Scan(&total); err != nil {
			return 0, fmt.Errorf("storage: measure forward queue: %w", err)
		}
		if total > maxBytes {
			ids, err := oldestForwardIDs(ctx, tx, where, args, total-maxBytes)
			if err != nil {
				return 0, err
			}
			deleted, err := deleteForwardIDs(ctx, tx, ids)
			if err != nil {
				return 0, err
			}
			evicted += deleted
		}
	}
	return evicted, nil
}

func forwardWhere(targetID string, perTarget bool) (string, []any) {
	if !perTarget {
		return "", nil
	}
	return " WHERE target_id = ?", []any{targetID}
}

// oldestForwardIDs returns the lowest-id rows whose payload_bytes cover at
// least overflow bytes.
func oldestForwardIDs(ctx context.Context, tx *sql.Tx, where string, args []any, overflow int64) ([]int64, error) {
	rows, err := tx.QueryContext(ctx,
		`SELECT id, payload_bytes FROM forward_queue`+where+` ORDER BY id ASC`, args...)
	if err != nil {
		return nil, fmt.Errorf("storage: select forward queue for trim: %w", err)
	}
	defer rows.Close()
	var ids []int64
	remaining := overflow
	for rows.Next() {
		var (
			id   int64
			size int64
		)
		if err := rows.Scan(&id, &size); err != nil {
			return nil, fmt.Errorf("storage: select forward queue for trim: %w", err)
		}
		ids = append(ids, id)
		remaining -= size
		if remaining <= 0 {
			break
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("storage: select forward queue for trim: %w", err)
	}
	return ids, nil
}

func deleteForwardIDs(ctx context.Context, tx *sql.Tx, ids []int64) (int, error) {
	const chunkSize = 500
	deleted := 0
	for start := 0; start < len(ids); start += chunkSize {
		end := min(start+chunkSize, len(ids))
		placeholders := make([]string, 0, end-start)
		args := make([]any, 0, end-start)
		for _, id := range ids[start:end] {
			placeholders = append(placeholders, "?")
			args = append(args, id)
		}
		result, err := tx.ExecContext(ctx,
			`DELETE FROM forward_queue WHERE id IN (`+strings.Join(placeholders, ",")+`)`, args...)
		if err != nil {
			return deleted, fmt.Errorf("storage: trim forward queue bytes: %w", err)
		}
		affected, err := result.RowsAffected()
		if err != nil {
			return deleted, fmt.Errorf("storage: trim forward queue bytes: %w", err)
		}
		deleted += int(affected)
	}
	return deleted, nil
}
