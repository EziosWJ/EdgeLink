package control

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/scheduler"
)

// ManualChannels returns channels reserved by diagnostic writes.
func (e *Engine) ManualChannels() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	channels := make([]string, 0, len(e.manual))
	for channel := range e.manual {
		channels = append(channels, channel)
	}
	return channels
}

// ManualWrite submits one audited diagnostic write. A raw request can address
// an unconfigured unit, so it reserves the channel until the scheduler finishes.
func (e *Engine) ManualWrite(ctx context.Context, channel, deviceID string, request modbus.Request) (modbus.TransactionResult, error) {
	record, err := e.admitManualWrite(ctx, channel, deviceID, request)
	if err != nil {
		return modbus.TransactionResult{}, err
	}
	defer func() {
		e.mu.Lock()
		delete(e.manual, channel)
		e.mu.Unlock()
		e.runs.Done()
	}()

	jobCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(e.ctx, cancel)
	defer stop()
	results := make(chan modbus.TransactionResult, 1)
	err = e.scheduler.Submit(jobCtx, scheduler.SubmitRequest{
		ChannelID: channel, DeviceID: deviceID, Kind: scheduler.JobManual,
		Priority: scheduler.PriorityManual, Request: request, NoRetry: true,
		JobContext: jobCtx, ResultCh: results,
	})
	result := modbus.TransactionResult{Err: err}
	if err == nil {
		result = <-results
	}
	finished := time.Now()
	record.FinishedAt = &finished
	step := StepResult{
		StepID: "manual_tx", Type: "modbus_write", StartedAt: record.CreatedAt, FinishedAt: finished,
		RawTXHex: hex.EncodeToString(result.RawTX), RawRXHex: hex.EncodeToString(result.RawRX),
	}
	record.Status = StatusSucceeded
	switch {
	case result.Err != nil:
		record.Status, record.ErrorMessage = StatusFailed, result.Err.Error()
		if result.MayHaveSent {
			record.Status = StatusUnknownTimeout
		}
	case result.Response.ExceptionCode != 0:
		record.Status = StatusFailed
		record.ErrorMessage = fmt.Sprintf("Modbus exception 0x%02x", result.Response.ExceptionCode)
	}
	step.Status, step.Error = record.Status, record.ErrorMessage
	record.Steps = []StepResult{step}
	if auditErr := e.audit.Update(record); auditErr != nil {
		return result, fmt.Errorf("%w: %w", ErrStorageUnavailable, auditErr)
	}
	return result, err
}

func (e *Engine) admitManualWrite(ctx context.Context, channel, deviceID string, request modbus.Request) (Execution, error) {
	release, err := e.beginAdmission(ctx)
	if err != nil {
		return Execution{}, err
	}
	defer release()
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := e.admissionContext(ctx); err != nil {
		return Execution{}, err
	}
	for _, target := range e.devices {
		if target.packageVersion != "" && target.channel == channel && target.slaveID == request.SlaveID {
			return Execution{}, fmt.Errorf("%w: package write requires independent field authorization", ErrPrecondition)
		}
	}
	if deviceID != "" {
		device, ok := e.devices[deviceID]
		if !ok || device.channel != channel || device.slaveID != request.SlaveID {
			return Execution{}, fmt.Errorf("%w: device does not match channel and unit", ErrInvalidControl)
		}
	}
	if _, busy := e.manual[channel]; busy {
		return Execution{}, ErrControlBusy
	}
	for active := range e.active {
		if e.devices[active].channel == channel {
			return Execution{}, ErrControlBusy
		}
	}
	payload, err := json.Marshal(struct {
		Channel string         `json:"channel_id"`
		Request modbus.Request `json:"request"`
	}{Channel: channel, Request: request})
	if err != nil {
		return Execution{}, err
	}
	record := Execution{
		ExecID: executionID(), Source: "manual_tx", DeviceID: deviceID, ControlTemplateID: "manual_tx",
		ParamsJSON: payload, Status: StatusAccepted, CreatedAt: time.Now(),
	}
	stored, created, err := e.audit.Create(record)
	if err != nil {
		return Execution{}, fmt.Errorf("%w: %w", ErrStorageUnavailable, err)
	}
	if !created {
		return Execution{}, ErrStorageUnavailable
	}
	e.manual[channel] = struct{}{}
	e.runs.Add(1)
	return stored, nil
}
