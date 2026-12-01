package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/point"
)

// HistoryRow is one point_history row. ValueText preserves int64/uint64
// precision that ValueNum cannot carry through a float64.
type HistoryRow struct {
	TSMS      int64    `json:"ts_ms"`
	DeviceID  string   `json:"device_id"`
	PointID   string   `json:"point_id"`
	DataType  string   `json:"data_type"`
	ValueNum  *float64 `json:"value_num"`
	ValueText string   `json:"value_text"`
	Quality   string   `json:"quality"`
}

// HistoryRecord is a stored history row.
type HistoryRecord struct {
	ID        int64    `json:"id"`
	TSMS      int64    `json:"ts_ms"`
	DeviceID  string   `json:"device_id"`
	PointID   string   `json:"point_id"`
	DataType  string   `json:"data_type"`
	ValueNum  *float64 `json:"value_num"`
	ValueText string   `json:"value_text"`
	Quality   string   `json:"quality"`
}

// HistoryQuery filters point_history. Cursor is the last seen row ID.
type HistoryQuery struct {
	DeviceID string
	PointID  string
	StartMS  int64
	EndMS    int64
	Limit    int
	Cursor   int64
}

// HistoryPage is a cursor page of history rows.
type HistoryPage struct {
	Items      []HistoryRecord `json:"items"`
	NextCursor string          `json:"next_cursor"`
	HasMore    bool            `json:"has_more"`
}

// HistoryOptions bounds the asynchronous batch pipeline.
type HistoryOptions struct {
	FlushInterval time.Duration
	FlushSize     int
	MaxBatch      int
}

func (o HistoryOptions) withDefaults() HistoryOptions {
	if o.FlushInterval <= 0 {
		o.FlushInterval = time.Second
	}
	if o.FlushSize <= 0 {
		o.FlushSize = 200
	}
	if o.MaxBatch <= 0 {
		o.MaxBatch = 4096
	}
	if o.FlushSize > o.MaxBatch {
		o.FlushSize = o.MaxBatch
	}
	return o
}

type pointKey struct{ device, point string }

type historyPolicy struct {
	policy      string
	interval    time.Duration
	deadband    float64
	minInterval time.Duration
}

type historyPointState struct {
	seen   bool
	lastAt time.Time
	last   any
}

// historyFilter applies the six history policies to committed point values.
// Only good samples with an engineering value are eligible.
type historyFilter struct {
	mu       sync.Mutex
	policies map[pointKey]historyPolicy
	state    map[pointKey]*historyPointState
}

func newHistoryFilter(bundle *config.Bundle) *historyFilter {
	f := &historyFilter{
		policies: make(map[pointKey]historyPolicy),
		state:    make(map[pointKey]*historyPointState),
	}
	type templateKey struct{ id, version string }
	templates := make(map[templateKey]config.DeviceTemplate, len(bundle.Templates))
	for _, template := range bundle.Templates {
		templates[templateKey{template.ID, template.Version}] = template
	}
	for _, device := range bundle.Devices {
		template := templates[templateKey{device.TemplateID, device.TemplateVersion}]
		add := func(id string, history *config.History) {
			if history == nil {
				return
			}
			f.policies[pointKey{device.ID, id}] = compileHistoryPolicy(*history)
		}
		for _, p := range template.Points {
			history := p.History
			if device.Overrides != nil {
				if override, ok := device.Overrides.PointHistory[p.ID]; ok {
					history = &override
				}
			}
			add(p.ID, history)
		}
		for _, p := range template.VirtualPoints {
			history := p.History
			if device.Overrides != nil {
				if override, ok := device.Overrides.PointHistory[p.ID]; ok {
					history = &override
				}
			}
			add(p.ID, history)
		}
	}
	return f
}

func compileHistoryPolicy(source config.History) historyPolicy {
	p := historyPolicy{policy: source.Policy}
	if p.policy == "" {
		p.policy = "none"
	}
	p.interval = time.Duration(max(0, source.IntervalMS)) * time.Millisecond
	p.minInterval = time.Duration(max(0, source.MinIntervalMS)) * time.Millisecond
	if len(source.Deadband) != 0 {
		var value json.Number
		decoder := json.NewDecoder(bytes.NewReader(source.Deadband))
		decoder.UseNumber()
		if decoder.Decode(&value) == nil {
			if n, err := strconv.ParseFloat(value.String(), 64); err == nil && !math.IsNaN(n) && !math.IsInf(n, 0) {
				p.deadband = math.Abs(n)
			}
		}
	}
	return p
}

// accept reports whether the automatic pipeline writes this value.
func (f *historyFilter) accept(value point.PointValue, at time.Time) bool {
	if value.Quality != point.QualityGood || value.EngValue == nil {
		return false
	}
	key := pointKey{value.DeviceID, value.PointID}
	f.mu.Lock()
	defer f.mu.Unlock()
	policy, ok := f.policies[key]
	if !ok {
		return false
	}
	state := f.state[key]
	if state == nil {
		state = &historyPointState{}
		f.state[key] = state
	}
	switch policy.policy {
	case "all":
	case "periodic":
		if state.seen && at.Sub(state.lastAt) < policy.interval {
			return false
		}
	case "on_change":
		if state.seen && reflect.DeepEqual(state.last, value.EngValue) {
			return false
		}
		if state.seen && policy.minInterval > 0 && at.Sub(state.lastAt) < policy.minInterval {
			return false
		}
	case "deadband":
		if state.seen {
			previous, previousOK := numericValue(state.last)
			current, currentOK := numericValue(value.EngValue)
			if previousOK && currentOK {
				if math.Abs(current-previous) < policy.deadband {
					return false
				}
			} else if reflect.DeepEqual(state.last, value.EngValue) {
				return false
			}
			if policy.minInterval > 0 && at.Sub(state.lastAt) < policy.minInterval {
				return false
			}
		}
	case "on_event":
		return false
	default: // none and unknown policies are not persisted
		return false
	}
	state.seen, state.lastAt, state.last = true, at, value.EngValue
	return true
}

// configured reports whether a good sample has a non-none policy. It is used
// for dropped-row accounting while storage is degraded, so no policy state
// advances.
func (f *historyFilter) configured(value point.PointValue) bool {
	if value.Quality != point.QualityGood || value.EngValue == nil {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	policy, ok := f.policies[pointKey{value.DeviceID, value.PointID}]
	return ok && policy.policy != "none"
}

// acceptEvent is the explicit rule/script path for the on_event policy. It
// also reports whether the point is configured for on_event.
func (f *historyFilter) acceptEvent(value point.PointValue) bool {
	if value.Quality != point.QualityGood || value.EngValue == nil {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	policy, ok := f.policies[pointKey{value.DeviceID, value.PointID}]
	return ok && policy.policy == "on_event"
}

func numericValue(value any) (float64, bool) {
	switch v := value.(type) {
	case float64:
		return v, !math.IsNaN(v) && !math.IsInf(v, 0)
	case float32:
		return float64(v), true
	case int:
		return float64(v), true
	case int8:
		return float64(v), true
	case int16:
		return float64(v), true
	case int32:
		return float64(v), true
	case int64:
		return float64(v), true
	case uint:
		return float64(v), true
	case uint8:
		return float64(v), true
	case uint16:
		return float64(v), true
	case uint32:
		return float64(v), true
	case uint64:
		return float64(v), true
	case json.Number:
		n, err := strconv.ParseFloat(v.String(), 64)
		return n, err == nil && !math.IsNaN(n) && !math.IsInf(n, 0)
	case bool:
		if v {
			return 1, true
		}
		return 0, true
	default:
		return 0, false
	}
}

func historyRow(value point.PointValue, at time.Time) HistoryRow {
	row := HistoryRow{
		TSMS: at.UnixMilli(), DeviceID: value.DeviceID, PointID: value.PointID,
		DataType: value.DataType, Quality: string(value.Quality),
	}
	if n, ok := numericValue(value.EngValue); ok {
		row.ValueNum = &n
	}
	row.ValueText = exactText(value.EngValue)
	return row
}

func exactText(value any) string {
	switch v := value.(type) {
	case nil:
		return ""
	case string:
		return v
	case bool:
		return strconv.FormatBool(v)
	case float64:
		return strconv.FormatFloat(v, 'g', -1, 64)
	case float32:
		return strconv.FormatFloat(float64(v), 'g', -1, 32)
	case int:
		return strconv.FormatInt(int64(v), 10)
	case int8:
		return strconv.FormatInt(int64(v), 10)
	case int16:
		return strconv.FormatInt(int64(v), 10)
	case int32:
		return strconv.FormatInt(int64(v), 10)
	case int64:
		return strconv.FormatInt(v, 10)
	case uint:
		return strconv.FormatUint(uint64(v), 10)
	case uint8:
		return strconv.FormatUint(uint64(v), 10)
	case uint16:
		return strconv.FormatUint(uint64(v), 10)
	case uint32:
		return strconv.FormatUint(uint64(v), 10)
	case uint64:
		return strconv.FormatUint(v, 10)
	case json.Number:
		return v.String()
	default:
		return fmt.Sprint(v)
	}
}

// HistoryWriter consumes committed point batches, applies history policies
// and flushes bounded transactions to point_history.
type HistoryWriter struct {
	ctx    context.Context
	cancel context.CancelFunc
	store  *Storage
	filter *historyFilter
	in     <-chan event.PointBatchEvent
	logger *slog.Logger
	opts   HistoryOptions
	done   chan struct{}
	once   sync.Once
}

// NewHistoryWriter starts the asynchronous history pipeline.
func NewHistoryWriter(ctx context.Context, bundle *config.Bundle, store *Storage, bus *event.Bus, logger *slog.Logger) (*HistoryWriter, error) {
	return NewHistoryWriterWithOptions(ctx, bundle, store, bus, logger, HistoryOptions{})
}

// NewHistoryWriterWithOptions allows tests to tighten batch thresholds.
func NewHistoryWriterWithOptions(ctx context.Context, bundle *config.Bundle, store *Storage, bus *event.Bus, logger *slog.Logger, opts HistoryOptions) (*HistoryWriter, error) {
	if bundle == nil || store == nil || bus == nil {
		return nil, fmt.Errorf("history writer requires a bundle, storage and event bus")
	}
	if logger == nil {
		logger = slog.Default()
	}
	child, cancel := context.WithCancel(ctx)
	w := &HistoryWriter{
		ctx: child, cancel: cancel, store: store, filter: newHistoryFilter(bundle),
		in: bus.SubscribeRules(child), logger: logger, opts: opts.withDefaults(), done: make(chan struct{}),
	}
	go w.run()
	return w, nil
}

// RecordEvent writes on_event points explicitly. Callers should pass values
// already committed to the point store.
func (w *HistoryWriter) RecordEvent(values []point.PointValue) {
	now := time.Now()
	rows := make([]HistoryRow, 0, len(values))
	for _, value := range values {
		if w.filter.acceptEvent(value) {
			rows = append(rows, historyRow(value, now))
		}
	}
	if w.store.Degraded() {
		w.store.recordHistory(0, uint64(len(rows)))
		return
	}
	w.flush(rows)
}

// Metrics returns the storage counters, including rows skipped while degraded.
func (w *HistoryWriter) Metrics() Stats { return w.store.Stats() }

func (w *HistoryWriter) run() {
	defer close(w.done)
	ticker := time.NewTicker(w.opts.FlushInterval)
	defer ticker.Stop()
	batch := make([]HistoryRow, 0, w.opts.MaxBatch)
	for {
		select {
		case <-w.ctx.Done():
			for batchEvent := range w.in {
				batch = w.collect(batch, batchEvent)
			}
			w.flush(batch)
			return
		case batchEvent, open := <-w.in:
			if !open {
				w.flush(batch)
				return
			}
			batch = w.collect(batch, batchEvent)
			if len(batch) >= w.opts.FlushSize {
				w.flushAndReset(&batch)
			}
		case <-ticker.C:
			w.flushAndReset(&batch)
		}
	}
}

func (w *HistoryWriter) collect(batch []HistoryRow, batchEvent event.PointBatchEvent) []HistoryRow {
	at := batchEvent.SampledAt
	if at.IsZero() {
		at = time.Now()
	}
	if w.store.Degraded() {
		dropped := uint64(0)
		for _, value := range batchEvent.Values {
			if w.filter.configured(value) {
				dropped++
			}
		}
		w.store.recordHistory(0, dropped)
		return batch
	}
	for _, value := range batchEvent.Values {
		if w.filter.accept(value, at) {
			batch = append(batch, historyRow(value, at))
		}
	}
	return batch
}

func (w *HistoryWriter) flushAndReset(batch *[]HistoryRow) {
	w.flush(*batch)
	*batch = (*batch)[:0]
}

func (w *HistoryWriter) flush(rows []HistoryRow) {
	if len(rows) == 0 {
		return
	}
	if err := w.store.InsertHistory(context.Background(), rows); err != nil {
		w.store.recordWriteError(err)
		w.store.recordHistory(0, uint64(len(rows)))
		w.logger.Warn("history flush failed", "rows", len(rows), "error", err)
		return
	}
	w.store.recordHistory(uint64(len(rows)), 0)
}

// Close cancels the subscription, drains buffered batches and waits for the
// final flush.
func (w *HistoryWriter) Close() {
	w.once.Do(func() {
		w.cancel()
		<-w.done
	})
}

// InsertHistory writes rows in one BEGIN IMMEDIATE transaction.
func (s *Storage) InsertHistory(ctx context.Context, rows []HistoryRow) error {
	if len(rows) == 0 {
		return nil
	}
	tx, err := s.write.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("storage: begin history transaction: %w", err)
	}
	statement, err := tx.PrepareContext(ctx, `INSERT INTO point_history
		(ts_ms, device_id, point_id, data_type, value_num, value_text, quality)
		VALUES (?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("storage: prepare history insert: %w", err)
	}
	for _, row := range rows {
		if _, err := statement.ExecContext(ctx, row.TSMS, row.DeviceID, row.PointID, row.DataType,
			row.ValueNum, row.ValueText, row.Quality); err != nil {
			statement.Close()
			_ = tx.Rollback()
			return fmt.Errorf("storage: insert history: %w", err)
		}
	}
	if err := statement.Close(); err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("storage: close history statement: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("storage: commit history: %w", err)
	}
	return nil
}

// QueryHistory returns newest rows first with a stable ID cursor.
func (s *Storage) QueryHistory(ctx context.Context, query HistoryQuery) (HistoryPage, error) {
	limit := query.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}
	var clauses []string
	var args []any
	if query.DeviceID != "" {
		clauses = append(clauses, "device_id = ?")
		args = append(args, query.DeviceID)
	}
	if query.PointID != "" {
		clauses = append(clauses, "point_id = ?")
		args = append(args, query.PointID)
	}
	if query.StartMS > 0 {
		clauses = append(clauses, "ts_ms >= ?")
		args = append(args, query.StartMS)
	}
	if query.EndMS > 0 {
		clauses = append(clauses, "ts_ms <= ?")
		args = append(args, query.EndMS)
	}
	if query.Cursor > 0 {
		clauses = append(clauses, "id < ?")
		args = append(args, query.Cursor)
	}
	statement := `SELECT id, ts_ms, device_id, point_id, data_type, value_num, value_text, quality
		FROM point_history`
	if clauses := strings.Join(clauses, " AND "); clauses != "" {
		statement += " WHERE " + clauses
	}
	statement += " ORDER BY ts_ms DESC, id DESC LIMIT ?"
	args = append(args, limit+1)

	rows, err := s.read.QueryContext(ctx, statement, args...)
	if err != nil {
		return HistoryPage{}, fmt.Errorf("storage: query history: %w", err)
	}
	defer rows.Close()
	page := HistoryPage{Items: make([]HistoryRecord, 0, limit)}
	for rows.Next() {
		var (
			record   HistoryRecord
			valueNum *float64
		)
		if err := rows.Scan(&record.ID, &record.TSMS, &record.DeviceID, &record.PointID,
			&record.DataType, &valueNum, &record.ValueText, &record.Quality); err != nil {
			return HistoryPage{}, fmt.Errorf("storage: query history: %w", err)
		}
		record.ValueNum = valueNum
		page.Items = append(page.Items, record)
	}
	if err := rows.Err(); err != nil {
		return HistoryPage{}, fmt.Errorf("storage: query history: %w", err)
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
