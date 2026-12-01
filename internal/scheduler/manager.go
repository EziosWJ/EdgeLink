package scheduler

import (
	"bytes"
	"context"
	"fmt"
	"sync"

	"github.com/EziosWJ/EdgeLink/internal/modbus"
)

type ChannelManager struct {
	channels map[string]*worker
	devices  map[string]*worker
	cancel   context.CancelFunc
	start    sync.Once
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
		channels: make(map[string]*worker, len(configs)),
		devices:  make(map[string]*worker),
		cancel:   cancel,
	}
	for _, cfg := range configs {
		if cfg.ID == "" || cfg.Conn == nil || m.channels[cfg.ID] != nil {
			cancel()
			return nil, fmt.Errorf("scheduler: missing or duplicate channel configuration for %q", cfg.ID)
		}
		w, err := newWorker(ctx, cfg)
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

// Start launches the configured workers once.
func (m *ChannelManager) Start() {
	m.start.Do(func() {
		for _, w := range m.channels {
			m.workers.Add(1)
			go func() {
				defer m.workers.Done()
				w.run()
			}()
		}
	})
}

// Close cancels workers, completes queued submissions with cancellation, and
// waits for all workers to close their connections. It is safe to call twice.
func (m *ChannelManager) Close() {
	m.cancel()
	m.Start() // Workers also drain any queued submissions if closed before Start.
	m.workers.Wait()
}

func (m *ChannelManager) Submit(ctx context.Context, req SubmitRequest) error {
	w := m.channels[req.ChannelID]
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
	w := m.devices[deviceID]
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
	w := m.devices[deviceID]
	if w == nil {
		return ErrUnknownTask
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.setTaskEnabled(taskKey{deviceID, taskID}, enabled)
}

func (m *ChannelManager) ChannelStats(channelID string) (ChannelMetrics, bool) {
	w := m.channels[channelID]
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
	w := m.devices[deviceID]
	if w == nil {
		return DeviceHealth{}, false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.deviceByID[deviceID].health, true
}
