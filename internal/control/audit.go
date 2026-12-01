package control

import (
	"bytes"
	"errors"
	"slices"
	"sync"
)

// AuditStore writes complete execution snapshots synchronously. Create returns
// the existing execution and created=false when a nonempty key is in use.
// Lookup and Create enforce a single global namespace for nonempty keys.
type AuditStore interface {
	Create(Execution) (record Execution, created bool, err error)
	Update(Execution) error
	ByIdempotencyKey(string) (Execution, bool, error)
	Get(string) (Execution, bool, error)
	// List returns records in reverse creation order.
	List() ([]Execution, error)
}

// MemoryAuditStore stores executions for the lifetime of the process.
type MemoryAuditStore struct {
	mu      sync.RWMutex
	records map[string]Execution
	keys    map[string]string
	order   []string
}

var _ AuditStore = (*MemoryAuditStore)(nil)

func NewMemoryAuditStore() *MemoryAuditStore {
	return &MemoryAuditStore{
		records: make(map[string]Execution),
		keys:    make(map[string]string),
	}
}

func (s *MemoryAuditStore) Create(record Execution) (Execution, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if record.IdempotencyKey != "" {
		if id, ok := s.keys[record.IdempotencyKey]; ok {
			return cloneExecution(s.records[id]), false, nil
		}
	}
	if _, exists := s.records[record.ExecID]; exists {
		return Execution{}, false, errors.New("duplicate execution ID")
	}
	s.records[record.ExecID] = cloneExecution(record)
	if record.IdempotencyKey != "" {
		s.keys[record.IdempotencyKey] = record.ExecID
	}
	s.order = append(s.order, record.ExecID)
	return cloneExecution(record), true, nil
}

func (s *MemoryAuditStore) Update(record Execution) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.records[record.ExecID]
	if !ok || current.IdempotencyKey != record.IdempotencyKey {
		return errors.New("execution ID or idempotency key does not match")
	}
	s.records[record.ExecID] = cloneExecution(record)
	return nil
}

func (s *MemoryAuditStore) ByIdempotencyKey(key string) (Execution, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	id, ok := s.keys[key]
	if !ok {
		return Execution{}, false, nil
	}
	return cloneExecution(s.records[id]), true, nil
}

func (s *MemoryAuditStore) Get(id string) (Execution, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	record, ok := s.records[id]
	return cloneExecution(record), ok, nil
}

// List returns snapshots in reverse creation order.
func (s *MemoryAuditStore) List() ([]Execution, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	records := make([]Execution, 0, len(s.order))
	for i := len(s.order) - 1; i >= 0; i-- {
		records = append(records, cloneExecution(s.records[s.order[i]]))
	}
	return records, nil
}

func cloneExecution(record Execution) Execution {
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
