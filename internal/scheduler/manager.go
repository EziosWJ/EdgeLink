package scheduler

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/EziosWJ/EdgeLink/internal/modbus"
)

type ChannelManager struct {
	mu       sync.RWMutex
	ctx      context.Context
	channels map[string]*worker
	devices  map[string]*worker
	cancel   context.CancelFunc
	start    sync.Once
	started  bool
	closed   bool
	workers  sync.WaitGroup
}

var _ Manager = (*ChannelManager)(nil)

// NewManager starts one worker per configured channel after validating all
// channel and task descriptions.
func NewManager(ctx context.Context, configs []ChannelConfig) (*ChannelManager, error) {
	m, err := PrepareManager(ctx, configs)
	if err != nil {
		return nil, err
	}
	m.Start()
	return m, nil
}

// PrepareManager validates channel and task descriptions so consumers can
// subscribe to acquisition events before the workers start.
func PrepareManager(ctx context.Context, configs []ChannelConfig) (*ChannelManager, error) {
	ctx, cancel := context.WithCancel(ctx)
	m := &ChannelManager{
		ctx:      ctx,
		channels: make(map[string]*worker, len(configs)),
		devices:  make(map[string]*worker),
		cancel:   cancel,
	}
	for _, cfg := range configs {
		if cfg.ID == "" || cfg.Conn == nil || m.channels[cfg.ID] != nil {
			cancel()
			return nil, fmt.Errorf("scheduler: missing or duplicate channel configuration for %q", cfg.ID)
		}
		w, err := m.newWorker(cfg)
		if err != nil {
			cancel()
			return nil, fmt.Errorf("scheduler: channel %q: %w", cfg.ID, err)
		}
		for _, device := range w.devices {
			if m.devices[device.id] != nil {
				cancel()
				return nil, fmt.Errorf("scheduler: duplicate device %q", device.id)
			}
			m.devices[device.id] = w
		}
		m.channels[cfg.ID] = w
	}
	return m, nil
}

func (m *ChannelManager) newWorker(cfg ChannelConfig) (*worker, error) {
	ctx, cancel := context.WithCancel(m.ctx)
	w, err := newWorker(ctx, cfg)
	if err != nil {
		cancel()
		return nil, err
	}
	w.cancel = cancel
	return w, nil
}

// Start launches the configured workers once.
func (m *ChannelManager) Start() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.start.Do(func() {
		m.started = true
		for _, w := range m.channels {
			m.startWorker(w)
		}
	})
}

func (m *ChannelManager) startWorker(w *worker) {
	m.workers.Add(1)
	go func() {
		defer m.workers.Done()
		w.run()
	}()
}

// Close cancels workers, completes queued submissions with cancellation, and
// waits for all workers to close their connections. It is safe to call twice.
func (m *ChannelManager) Close() {
	m.mu.Lock()
	if !m.closed {
		m.closed = true
		m.cancel()
	}
	m.mu.Unlock()
	m.Start() // Workers also drain any queued submissions if closed before Start.
	m.workers.Wait()
}

// ReplaceChannel stops the existing channel worker, if any, and starts a worker
// for cfg in its place. Other channels keep running. Submissions to the
// replaced channel are briefly rejected while its connection is closed.
// Call Start before ReplaceChannel; a worker that was never started is simply
// discarded.
func (m *ChannelManager) ReplaceChannel(cfg ChannelConfig) error {
	if cfg.ID == "" || cfg.Conn == nil {
		return fmt.Errorf("scheduler: missing channel configuration for %q", cfg.ID)
	}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return errors.New("scheduler: manager closed")
	}
	old := m.channels[cfg.ID]
	for _, device := range cfg.Devices {
		if device.ID == "" {
			m.mu.Unlock()
			return fmt.Errorf("scheduler: missing device ID on channel %q", cfg.ID)
		}
		if owner := m.devices[device.ID]; owner != nil && owner != old {
			m.mu.Unlock()
			return fmt.Errorf("scheduler: duplicate device %q", device.ID)
		}
	}
	replacement, err := m.newWorker(cfg)
	if err != nil {
		m.mu.Unlock()
		return fmt.Errorf("scheduler: channel %q: %w", cfg.ID, err)
	}
	if old != nil {
		delete(m.channels, cfg.ID)
		for _, device := range old.devices {
			if m.devices[device.id] == old {
				delete(m.devices, device.id)
			}
		}
	}
	m.channels[cfg.ID] = replacement
	for _, device := range replacement.devices {
		m.devices[device.id] = replacement
	}
	started := m.started
	m.mu.Unlock()

	if old != nil {
		old.cancel()
		if started {
			<-old.done
		}
	}
	if started {
		m.mu.Lock()
		if !m.closed {
			m.startWorker(replacement)
		}
		m.mu.Unlock()
	}
	return nil
}

// RemoveChannel stops a channel and removes its devices from submission.
func (m *ChannelManager) RemoveChannel(channelID string) error {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return errors.New("scheduler: manager closed")
	}
	old := m.channels[channelID]
	if old == nil {
		m.mu.Unlock()
		return ErrUnknownChannel
	}
	delete(m.channels, channelID)
	for _, device := range old.devices {
		if m.devices[device.id] == old {
			delete(m.devices, device.id)
		}
	}
	started := m.started
	m.mu.Unlock()
	old.cancel()
	if started {
		<-old.done
	}
	return nil
}

func (m *ChannelManager) Submit(ctx context.Context, req SubmitRequest) error {
	m.mu.RLock()
	w := m.channels[req.ChannelID]
	m.mu.RUnlock()
	if w == nil {
		return ErrUnknownChannel
	}
	if req.Priority < PriorityControl || req.Priority > PriorityProbe || req.Timeout < 0 {
		return fmt.Errorf("scheduler: invalid priority or timeout")
	}
	switch req.Kind {
	case JobPoll, JobControl, JobManual:
	default:
		return fmt.Errorf("scheduler: invalid job kind %q", req.Kind)
	}
	req.Request.Data = bytes.Clone(req.Request.Data)
	if _, err := modbus.EncodePDU(req.Request); err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.enqueue(ctx, req)
}

func (m *ChannelManager) TriggerTask(ctx context.Context, deviceID, taskID string) error {
	m.mu.RLock()
	w := m.devices[deviceID]
	m.mu.RUnlock()
	if w == nil {
		return ErrUnknownTask
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	task := w.tasks[taskKey{deviceID, taskID}]
	if task == nil {
		return ErrUnknownTask
	}
	return w.enqueue(ctx, task.request)
}

func (m *ChannelManager) SetTaskEnabled(deviceID, taskID string, enabled bool) error {
	m.mu.RLock()
	w := m.devices[deviceID]
	m.mu.RUnlock()
	if w == nil {
		return ErrUnknownTask
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.setTaskEnabled(taskKey{deviceID, taskID}, enabled)
}

func (m *ChannelManager) ChannelStats(channelID string) (ChannelMetrics, bool) {
	m.mu.RLock()
	w := m.channels[channelID]
	m.mu.RUnlock()
	if w == nil {
		return ChannelMetrics{}, false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	metrics := w.metrics
	metrics.QueueDepth = w.queue.size
	return metrics, true
}

func (m *ChannelManager) DeviceHealth(deviceID string) (DeviceHealth, bool) {
	m.mu.RLock()
	w := m.devices[deviceID]
	m.mu.RUnlock()
	if w == nil {
		return DeviceHealth{}, false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.deviceByID[deviceID].health, true
}
