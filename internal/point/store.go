package point

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
)

type Quality string

const (
	QualityInit    Quality = "init"
	QualityGood    Quality = "good"
	QualityBadComm Quality = "bad_comm"
	QualityInvalid Quality = "invalid"
	QualityStale   Quality = "stale"
	QualityPaused  Quality = "paused"
)

type PointValue struct {
	DeviceID      string    `json:"device_id"`
	PointID       string    `json:"point_id"`
	DataType      string    `json:"data_type"`
	RawValue      any       `json:"raw_value"`
	EngValue      any       `json:"eng_value"`
	Quality       Quality   `json:"quality"`
	SampledAt     time.Time `json:"sampled_at"`
	LastGoodValue any       `json:"last_good_value"`
	LastGoodAt    time.Time `json:"last_good_at"`
	Revision      uint64    `json:"revision"`
}

type pointKey struct {
	device, point string
}

type taskKey struct {
	device, task string
}

type physicalPoint struct {
	key       pointKey
	decoder   decoder
	decodeErr error
}

type stalePoint struct {
	key     pointKey
	afterMS int
}

type taskPlan struct {
	function modbus.FunctionCode
	dataSize int
	points   []physicalPoint
}

type templateKey struct {
	id, version string
}

// Store returns immutable copies of point values from atomic commits.
type Store struct {
	mu       sync.RWMutex
	values   map[pointKey]PointValue
	revision uint64

	// Configuration is fixed for the lifetime of the store.
	orderedKeys   []pointKey
	channelPoints map[string][]pointKey
	tasks         map[taskKey]*taskPlan
	stalePoints   []stalePoint
	virtual       []virtualPoint
	virtualKeys   map[pointKey]struct{}
}

// NewStore registers all device points from the bundle and prepares their read
// and virtual expression plans. Acquirable points start with init quality.
func NewStore(bundle *config.Bundle) (*Store, error) {
	if bundle == nil {
		return nil, fmt.Errorf("point store requires a config bundle")
	}
	s := &Store{
		values:        make(map[pointKey]PointValue),
		tasks:         make(map[taskKey]*taskPlan),
		channelPoints: make(map[string][]pointKey),
		virtualKeys:   make(map[pointKey]struct{}),
	}
	templates := make(map[templateKey]*config.DeviceTemplate, len(bundle.Templates))
	for i := range bundle.Templates {
		t := &bundle.Templates[i]
		templates[templateKey{t.ID, t.Version}] = t
	}
	var virtuals []virtualPoint
	for _, device := range bundle.Devices {
		t := templates[templateKey{device.TemplateID, device.TemplateVersion}]
		if t == nil {
			return nil, fmt.Errorf("device %q has no template %q at version %q", device.ID, device.TemplateID, device.TemplateVersion)
		}
		tasks := make(map[string]config.Task, len(t.Tasks))
		for _, task := range t.Tasks {
			tasks[task.ID] = task
		}
		for _, p := range t.Points {
			task, ok := tasks[p.TaskID]
			if !ok {
				return nil, fmt.Errorf("device %q point %q has no task %q", device.ID, p.ID, p.TaskID)
			}
			key := pointKey{device.ID, p.ID}
			if err := s.register(key, p.DataType); err != nil {
				return nil, err
			}
			if device.Enabled {
				s.channelPoints[device.ChannelID] = append(s.channelPoints[device.ChannelID], key)
			}
			d, err := newDecoder(p, task)
			tk := taskKey{device.ID, task.ID}
			plan := s.tasks[tk]
			if plan == nil {
				plan = &taskPlan{
					function: modbus.FunctionCode(task.FunctionCode),
					dataSize: readDataSize(task),
				}
				s.tasks[tk] = plan
			}
			plan.points = append(plan.points, physicalPoint{key: key, decoder: d, decodeErr: err})
			if p.StaleAfterMS > 0 {
				s.stalePoints = append(s.stalePoints, stalePoint{key: key, afterMS: p.StaleAfterMS})
			}
		}
		for _, p := range t.VirtualPoints {
			key := pointKey{device.ID, p.ID}
			if err := s.register(key, p.DataType); err != nil {
				return nil, err
			}
			s.virtualKeys[key] = struct{}{}
			virtuals = append(virtuals, newVirtualPoint(key, p))
		}
	}
	var err error
	s.virtual, err = orderVirtualPoints(virtuals, s.values)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	s.refreshVirtual(nil, &now, true)
	return s, nil
}

func readDataSize(task config.Task) int {
	switch task.FunctionCode {
	case int(modbus.FCReadCoils), int(modbus.FCReadDiscreteInputs):
		if task.Quantity > 0 && task.Quantity <= 2000 {
			return (task.Quantity + 7) / 8
		}
	case int(modbus.FCReadHoldingRegisters), int(modbus.FCReadInputRegisters):
		if task.Quantity > 0 && task.Quantity <= 125 {
			return 2 * task.Quantity
		}
	}
	return -1
}

func (s *Store) register(key pointKey, dataType string) error {
	if _, exists := s.values[key]; exists {
		return fmt.Errorf("duplicate point %q on device %q", key.point, key.device)
	}
	s.values[key] = PointValue{
		DeviceID: key.device, PointID: key.point, DataType: dataType, Quality: QualityInit,
	}
	s.orderedKeys = append(s.orderedKeys, key)
	return nil
}

// ApplyTask decodes a scheduler result and commits all task points with their
// affected virtual points. It returns the committed values in update order.
func (s *Store) ApplyTask(deviceID, taskID string, result modbus.TransactionResult, sampledAt time.Time) []PointValue {
	plan := s.tasks[taskKey{deviceID, taskID}]
	if plan == nil {
		return nil
	}
	quality := QualityGood
	switch {
	case result.Response.ExceptionCode != 0:
		quality = QualityInvalid
	case result.Err != nil:
		quality = QualityBadComm
	case result.Response.Function != plan.function || len(result.Response.Data) != plan.dataSize:
		quality = QualityInvalid
	}

	batch := make([]PointValue, len(plan.points))
	for i, p := range plan.points {
		value := PointValue{Quality: quality, SampledAt: sampledAt}
		if quality == QualityGood {
			if p.decodeErr != nil {
				value.Quality = QualityInvalid
			} else {
				var err error
				value.RawValue, value.EngValue, err = p.decoder.decode(result.Response.Data)
				if err != nil {
					value.Quality = QualityInvalid
				}
			}
		}
		batch[i] = value
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	for i, p := range plan.points {
		batch[i] = s.commit(p.key, batch[i])
	}
	return s.refreshVirtual(batch, &sampledAt, false)
}

// MarkCommunicationLoss atomically marks the channel's non-paused physical
// points and their dependent virtual points bad_comm, preserving samples. A
// nonempty deviceID limits the physical points to that device.
func (s *Store) MarkCommunicationLoss(channelID, deviceID string) []PointValue {
	s.mu.Lock()
	defer s.mu.Unlock()
	var batch []PointValue
	for _, key := range s.channelPoints[channelID] {
		if deviceID != "" && key.device != deviceID {
			continue
		}
		value := s.values[key]
		if value.Quality == QualityBadComm || value.Quality == QualityPaused {
			continue
		}
		value.Quality = QualityBadComm
		batch = append(batch, s.commit(key, value))
	}
	return s.refreshVirtual(batch, nil, false)
}

// PauseTask changes the quality of a task's points and propagates that change.
// A subsequent result refreshes their quality through ApplyTask.
func (s *Store) PauseTask(deviceID, taskID string, at time.Time) []PointValue {
	plan := s.tasks[taskKey{deviceID, taskID}]
	if plan == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var batch []PointValue
	for _, p := range plan.points {
		value := s.values[p.key]
		if value.Quality == QualityPaused {
			continue
		}
		value.Quality, value.SampledAt = QualityPaused, at
		value.EngValue = value.LastGoodValue
		batch = append(batch, s.commit(p.key, value))
	}
	return s.refreshVirtual(batch, &at, false)
}

// ScanStale atomically marks expired good samples stale, preserving their
// sample timestamps. Each point is reported only when its quality changes.
func (s *Store) ScanStale(now time.Time) []PointValue {
	s.mu.Lock()
	defer s.mu.Unlock()
	var batch []PointValue
	for _, p := range s.stalePoints {
		value := s.values[p.key]
		if value.Quality == QualityGood && now.Sub(value.SampledAt).Milliseconds() >= int64(p.afterMS) {
			value.Quality = QualityStale
			batch = append(batch, s.commit(p.key, value))
		}
	}
	return s.refreshVirtual(batch, &now, false)
}

// RunStaleScanner scans at interval until ctx is canceled. onBatch, when
// supplied, receives each changed batch outside the store lock.
func (s *Store) RunStaleScanner(ctx context.Context, interval time.Duration, onBatch func([]PointValue)) error {
	if interval <= 0 {
		return fmt.Errorf("stale scan interval must be positive")
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case now := <-ticker.C:
			batch := s.ScanStale(now)
			if len(batch) > 0 && onBatch != nil {
				onBatch(batch)
			}
		}
	}
}

func (s *Store) commit(key pointKey, value PointValue) PointValue {
	previous := s.values[key]
	value.DeviceID, value.PointID, value.DataType = key.device, key.point, previous.DataType
	if value.Quality == QualityGood {
		value.LastGoodValue, value.LastGoodAt = value.EngValue, value.SampledAt
	} else {
		value.LastGoodValue, value.LastGoodAt = previous.LastGoodValue, previous.LastGoodAt
	}
	s.revision++
	value.Revision = s.revision
	s.values[key] = value
	return value
}

// Rebind atomically replaces the configuration-derived plans while preserving
// values for points that still exist with the same data type. New points start
// at init quality and removed points disappear. Callers must serialize Rebind
// with task commits (the runtime updates mutex covers both).
func (s *Store) Rebind(bundle *config.Bundle) error {
	if bundle == nil {
		return fmt.Errorf("point store requires a config bundle")
	}
	next, err := NewStore(bundle)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	maxRevision := s.revision
	for key, value := range next.values {
		current, ok := s.values[key]
		if !ok || current.DataType != value.DataType {
			continue
		}
		next.values[key] = current
		maxRevision = max(maxRevision, current.Revision)
	}
	s.values = next.values
	s.orderedKeys = next.orderedKeys
	s.channelPoints = next.channelPoints
	s.tasks = next.tasks
	s.stalePoints = next.stalePoints
	s.virtual = next.virtual
	s.virtualKeys = next.virtualKeys
	s.revision = maxRevision
	now := time.Now()
	changed := make([]PointValue, 0, len(s.values))
	for _, value := range s.values {
		changed = append(changed, value)
	}
	// Recompute every virtual point against the preserved values.
	s.refreshVirtual(changed, &now, true)
	return nil
}

// Get returns a copy of one point's current value.
func (s *Store) Get(deviceID, pointID string) (PointValue, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	value, ok := s.values[pointKey{deviceID, pointID}]
	return value, ok
}

// Snapshot returns all points from one consistent view in configuration order.
func (s *Store) Snapshot() []PointValue {
	s.mu.RLock()
	defer s.mu.RUnlock()
	values := make([]PointValue, 0, len(s.orderedKeys))
	for _, key := range s.orderedKeys {
		values = append(values, s.values[key])
	}
	return values
}
