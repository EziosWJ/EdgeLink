package storage

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// FaultEvent is one occurrence or recovery record in fault_events.
type FaultEvent struct {
	ID         int64      `json:"id"`
	TSMS       int64      `json:"ts_ms"`
	EntityType string     `json:"entity_type"`
	EntityID   string     `json:"entity_id"`
	EventType  string     `json:"event_type"`
	Severity   string     `json:"severity"`
	Message    string     `json:"message"`
	ResolvedAt *time.Time `json:"resolved_at,omitempty"`
}

// FaultQuery filters a fault listing. Cursor is the last seen row ID.
type FaultQuery struct {
	EntityType     string
	EntityID       string
	UnresolvedOnly bool
	Limit          int
	Cursor         int64
}

// FaultPage is a cursor page of fault records.
type FaultPage struct {
	Items      []FaultEvent `json:"items"`
	NextCursor string       `json:"next_cursor"`
	HasMore    bool         `json:"has_more"`
}

// RecordFault synchronously commits a fault occurrence. Recovery is recorded
// by resolving the matching open row and, when useful, inserting an info event.
func (s *Storage) RecordFault(ctx context.Context, event FaultEvent) (int64, error) {
	if event.TSMS == 0 {
		event.TSMS = time.Now().UnixMilli()
	}
	var resolvedAt any
	if event.ResolvedAt != nil {
		resolvedAt = event.ResolvedAt.UnixMilli()
	}
	result, err := s.execWrite(ctx, event.Severity == "critical", `INSERT INTO fault_events
		(ts_ms, entity_type, entity_id, event_type, severity, message, resolved_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`,
		event.TSMS, event.EntityType, event.EntityID, event.EventType, event.Severity, event.Message, resolvedAt)
	if err != nil {
		s.recordWriteError(err)
		return 0, fmt.Errorf("storage: record fault: %w", err)
	}
	id, err := result.LastInsertId()
	if err != nil {
		return 0, fmt.Errorf("storage: record fault: %w", err)
	}
	return id, nil
}

// ResolveOpenFaults marks every unresolved fault for one entity as recovered
// and returns how many rows were closed.
func (s *Storage) ResolveOpenFaults(ctx context.Context, entityType, entityID string, at time.Time) (int64, error) {
	result, err := s.execWrite(ctx, true, `UPDATE fault_events SET resolved_at = ?
		WHERE entity_type = ? AND entity_id = ? AND resolved_at IS NULL`,
		at.UnixMilli(), entityType, entityID)
	if err != nil {
		s.recordWriteError(err)
		return 0, fmt.Errorf("storage: resolve faults: %w", err)
	}
	return result.RowsAffected()
}

// QueryFaults returns newest records first with a stable ID cursor.
func (s *Storage) QueryFaults(ctx context.Context, query FaultQuery) (FaultPage, error) {
	limit := query.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	var clauses []string
	var args []any
	if query.EntityType != "" {
		clauses = append(clauses, "entity_type = ?")
		args = append(args, query.EntityType)
	}
	if query.EntityID != "" {
		clauses = append(clauses, "entity_id = ?")
		args = append(args, query.EntityID)
	}
	if query.UnresolvedOnly {
		clauses = append(clauses, "resolved_at IS NULL")
	}
	if query.Cursor > 0 {
		clauses = append(clauses, "id < ?")
		args = append(args, query.Cursor)
	}
	statement := `SELECT id, ts_ms, entity_type, entity_id, event_type, severity, message, resolved_at
		FROM fault_events`
	if len(clauses) != 0 {
		statement += " WHERE " + strings.Join(clauses, " AND ")
	}
	statement += " ORDER BY ts_ms DESC, id DESC LIMIT ?"
	args = append(args, limit+1)

	rows, err := s.read.QueryContext(ctx, statement, args...)
	if err != nil {
		return FaultPage{}, fmt.Errorf("storage: query faults: %w", err)
	}
	defer rows.Close()
	page := FaultPage{Items: make([]FaultEvent, 0, limit)}
	for rows.Next() {
		var (
			event      FaultEvent
			resolvedAt sql.NullInt64
		)
		if err := rows.Scan(&event.ID, &event.TSMS, &event.EntityType, &event.EntityID,
			&event.EventType, &event.Severity, &event.Message, &resolvedAt); err != nil {
			return FaultPage{}, fmt.Errorf("storage: query faults: %w", err)
		}
		if resolvedAt.Valid {
			at := time.UnixMilli(resolvedAt.Int64).UTC()
			event.ResolvedAt = &at
		}
		page.Items = append(page.Items, event)
	}
	if err := rows.Err(); err != nil {
		return FaultPage{}, fmt.Errorf("storage: query faults: %w", err)
	}
	if len(page.Items) > limit {
		page.Items = page.Items[:limit]
		page.HasMore = true
	}
	if page.HasMore && len(page.Items) != 0 {
		page.NextCursor = strconv.FormatInt(page.Items[len(page.Items)-1].ID, 10)
	}
	return page, nil
}
