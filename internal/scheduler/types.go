// Package scheduler serializes Modbus transactions on each physical channel.
package scheduler

import (
	"context"
	"errors"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/diagnostics"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/transport"
)

type Priority uint8

const (
	PriorityControl Priority = 1
	PriorityManual  Priority = 2
	PriorityEvent   Priority = 3
	PriorityNormal  Priority = 4
	PriorityProbe   Priority = 5
)

type JobKind string

const (
	JobPoll    JobKind = "poll"
	JobControl JobKind = "control"
	JobManual  JobKind = "manual"
	JobProbe   JobKind = "probe" // Scheduled by the worker for offline devices.
)

var (
	ErrQueueFull      = errors.New("scheduler: channel queue full")
	ErrUnknownChannel = errors.New("scheduler: unknown channel")
	ErrUnknownTask    = errors.New("scheduler: unknown task")
	ErrTaskDisabled   = errors.New("scheduler: task disabled")
	ErrDeviceOffline  = errors.New("scheduler: device offline")
)

type SubmitRequest struct {
	ChannelID string
	DeviceID  string
	TaskID    string
	Kind      JobKind
	Priority  Priority
	Request   modbus.Request
	Timeout   time.Duration // Zero uses the channel timeout.
	NoRetry   bool
	// ResultCh is optional. Supply a dedicated buffer of one and keep it open
	// until the result arrives. The worker sends without blocking.
	ResultCh chan<- modbus.TransactionResult
}

type Manager interface {
	// Submit admits one asynchronous job. ctx controls admission. The manager's
	// context controls accepted work and its shutdown.
	Submit(ctx context.Context, req SubmitRequest) error
	TriggerTask(ctx context.Context, deviceID, taskID string) error
	SetTaskEnabled(deviceID, taskID string, enabled bool) error
	ChannelStats(channelID string) (ChannelMetrics, bool)
}

type ChannelMetrics struct {
	Connected    bool
	QueueDepth   int
	Dropped      uint64 // Normal and event submissions rejected because the queue was full.
	Transactions uint64 // Completed Modbus attempts, including retries.
	Retries      uint64
}

// ChannelConfig describes an enabled channel. The manager takes exclusive use
// of Conn after successful construction. Use a separate Conn for each channel.
type ChannelConfig struct {
	ID      string
	Conn    transport.Conn
	Timing  *Timing // Nil uses DefaultTiming.
	Devices []DeviceConfig
	// Diagnostics may be shared across channels. Nil creates a default ring
	// for this channel, available through ChannelManager.Diagnostics.
	Diagnostics *diagnostics.RingBuffer
}

// Diagnostics returns the diagnostic history for an existing channel.
func (m *ChannelManager) Diagnostics(channelID string) (*diagnostics.RingBuffer, bool) {
	w := m.channels[channelID]
	if w == nil {
		return nil, false
	}
	return w.diagnostics, true
}

type Timing struct {
	InterTxGap           time.Duration
	TransactionTimeout   time.Duration
	ReadRetries          int
	OfflineFailThreshold int
	OfflineProbeInterval time.Duration
	ReconnectBackoffMin  time.Duration
	ReconnectBackoffMax  time.Duration
}

func DefaultTiming() Timing {
	return Timing{
		InterTxGap:           100 * time.Millisecond,
		TransactionTimeout:   500 * time.Millisecond,
		ReadRetries:          1,
		OfflineFailThreshold: 3,
		OfflineProbeInterval: 5 * time.Second,
		ReconnectBackoffMin:  time.Second,
		ReconnectBackoffMax:  30 * time.Second,
	}
}

type DeviceConfig struct {
	ID    string
	Tasks []TaskConfig // Ordered by preference for choosing the probe.
}

type TaskConfig struct {
	ID       string
	Request  modbus.Request
	Interval time.Duration // Zero registers an event-only task.
	Timeout  time.Duration
	Enabled  bool
	// ResultCh receives periodic, triggered and probe results without blocking.
	// Keep it open while the manager runs and drain it to receive every result.
	ResultCh chan<- modbus.TransactionResult
}

func isRead(fc modbus.FunctionCode) bool {
	switch fc {
	case modbus.FCReadCoils, modbus.FCReadDiscreteInputs,
		modbus.FCReadHoldingRegisters, modbus.FCReadInputRegisters:
		return true
	default:
		return false
	}
}
