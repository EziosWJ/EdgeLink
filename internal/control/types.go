// Package control admits and executes device-scoped Modbus control sequences.
package control

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/scheduler"
)

var (
	ErrInvalidControl     = errors.New("control: invalid device, template, parameters or steps")
	ErrDeviceUnavailable  = errors.New("control: device or channel unavailable")
	ErrPrecondition       = errors.New("control: precondition failed")
	ErrControlBusy        = errors.New("control: device already has an active sequence")
	ErrStorageUnavailable = errors.New("control: audit storage unavailable")
	ErrUnknownTimeout     = errors.New("control: write outcome unknown")
)

type Status string

const (
	StatusRejected       Status = "rejected"
	StatusAccepted       Status = "accepted"
	StatusRunning        Status = "running"
	StatusSucceeded      Status = "succeeded"
	StatusFailed         Status = "failed"
	StatusUnknownTimeout Status = "unknown_timeout"
)

type ExecuteRequest struct {
	IdempotencyKey    string         `json:"idempotency_key,omitempty"`
	Source            string         `json:"source"`
	DeviceID          string         `json:"device_id"`
	ControlTemplateID string         `json:"control_template_id"`
	Params            map[string]any `json:"params"`
}

type Execution struct {
	ExecID            string          `json:"exec_id"`
	IdempotencyKey    string          `json:"idempotency_key,omitempty"`
	Source            string          `json:"source"`
	DeviceID          string          `json:"device_id"`
	ControlTemplateID string          `json:"control_template_id"`
	ParamsJSON        json.RawMessage `json:"params_json"`
	Status            Status          `json:"status"`
	Result            string          `json:"result,omitempty"`
	ErrorCode         string          `json:"error_code,omitempty"`
	ErrorMessage      string          `json:"error_message,omitempty"`
	Steps             []StepResult    `json:"steps"`
	CleanupError      string          `json:"cleanup_error,omitempty"`
	CreatedAt         time.Time       `json:"created_at"`
	FinishedAt        *time.Time      `json:"finished_at,omitempty"`
}

// StepResult describes one attempt. A retried read-back has one entry per
// attempt so that each raw exchange is available to the audit consumer.
type StepResult struct {
	StepID     string            `json:"step_id"`
	Type       string            `json:"type"`
	Status     Status            `json:"status"`
	Cleanup    bool              `json:"cleanup,omitempty"`
	Attempt    int               `json:"attempt,omitempty"`
	StartedAt  time.Time         `json:"started_at"`
	FinishedAt time.Time         `json:"finished_at"`
	RawTXHex   string            `json:"raw_tx_hex,omitempty"`
	RawRXHex   string            `json:"raw_rx_hex,omitempty"`
	Error      string            `json:"error,omitempty"`
	ReadFields []ReadFieldResult `json:"read_fields,omitempty"`
}

// ReadFieldResult contains scalar values decoded from this attempt's response.
type ReadFieldResult struct {
	ID    string `json:"id"`
	Name  string `json:"name"`
	Raw   any    `json:"raw,omitempty"`
	Value any    `json:"value,omitempty"`
	Label string `json:"label,omitempty"`
	Unit  string `json:"unit,omitempty"`
	Error string `json:"error,omitempty"`
}

// Scheduler is implemented by scheduler.ChannelManager. After successful
// admission it must complete ResultCh even when the job is canceled.
type Scheduler interface {
	Submit(context.Context, scheduler.SubmitRequest) error
	ChannelStats(string) (scheduler.ChannelMetrics, bool)
	DeviceHealth(string) (scheduler.DeviceHealth, bool)
}

// PointReader supplies a consistent realtime snapshot for each condition check.
type PointReader interface {
	Snapshot() []point.PointValue
}

// ScriptInvoker runs the on_control script bound to a control template. It
// blocks until the script finishes or its context is canceled.
type ScriptInvoker interface {
	InvokeControl(ctx context.Context, deviceID, scriptID string, params map[string]any) error
}
