package control

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/rule"
	"github.com/EziosWJ/EdgeLink/internal/scheduler"
)

var errDeviceException = errors.New("Modbus exception")

func (e *Engine) run(record Execution, channel string, main, cleanup []step) {
	defer e.runs.Done()

	record.Status = StatusRunning
	if err := e.update(record); err != nil {
		e.finish(record, err)
		return
	}
	var hasRead, hasReadBack, hasWrite bool
	for _, s := range main {
		err := e.runStep(&record, channel, s, false)
		if err != nil {
			if !errors.Is(err, ErrUnknownTimeout) && !errors.Is(err, ErrStorageUnavailable) && e.ctx.Err() == nil {
				err = e.runCleanup(&record, channel, cleanup, err)
			}
			e.finish(record, err)
			return
		}
		hasRead = hasRead || s.kind == "modbus_read"
		hasReadBack = hasReadBack || s.kind == "read_back"
		hasWrite = hasWrite || s.kind == "modbus_write"
	}
	switch {
	case hasRead:
		record.Result = "read_completed"
	case hasReadBack:
		record.Result = "read_back_confirmed"
	case hasWrite:
		record.Result = "write_acked"
	}
	e.finish(record, nil)
}

// runScript delegates an execution to its bound on_control script. The
// script runs under the control engine's device reservation, so a nested
// control.execute for the same device is rejected as busy.
func (e *Engine) runScript(record Execution, scriptID string, params map[string]any, invoker ScriptInvoker) {
	defer e.runs.Done()

	record.Status = StatusRunning
	if err := e.update(record); err != nil {
		e.finish(record, err)
		return
	}
	started := time.Now()
	err := invoker.InvokeControl(e.ctx, record.DeviceID, scriptID, params)
	step := StepResult{
		StepID: scriptID, Type: "script", StartedAt: started, FinishedAt: time.Now(),
		Status: StatusSucceeded,
	}
	if err != nil {
		step.Status = StatusFailed
		step.Error = err.Error()
	}
	record.Steps = append(record.Steps, step)
	if err == nil {
		record.Result = "script_completed"
	}
	e.finish(record, err)
}

func (e *Engine) runCleanup(record *Execution, channel string, steps []step, mainErr error) error {
	for _, s := range steps {
		if err := e.runStep(record, channel, s, true); err != nil {
			if record.CleanupError != "" {
				record.CleanupError += "\n"
			}
			record.CleanupError += err.Error()
			if errors.Is(err, ErrUnknownTimeout) || errors.Is(err, ErrStorageUnavailable) || e.ctx.Err() != nil {
				return errors.Join(mainErr, err)
			}
			if err := e.update(*record); err != nil {
				return errors.Join(mainErr, err)
			}
		}
	}
	return mainErr
}

func (e *Engine) finish(record Execution, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	defer delete(e.active, record.DeviceID)
	if done := e.completion[record.ExecID]; done != nil {
		defer delete(e.completion, record.ExecID)
		defer close(done)
	}

	now := time.Now()
	record.FinishedAt = &now
	switch {
	case err == nil:
		record.Status = StatusSucceeded
	case errors.Is(err, ErrUnknownTimeout):
		record.Status = StatusUnknownTimeout
		record.ErrorCode = "UnknownTimeout"
	case errors.Is(err, ErrStorageUnavailable):
		record.Status = StatusFailed
		record.ErrorCode = "StorageUnavailable"
	default:
		record.Status = StatusFailed
		record.ErrorCode = "StepFailed"
		switch {
		case errors.Is(err, scheduler.ErrQueueFull):
			record.ErrorCode = "QueueFull"
		case errors.Is(err, errDeviceException):
			record.ErrorCode = "DeviceException"
		case errors.Is(err, context.Canceled):
			record.ErrorCode = "Canceled"
		case isReadTimeout(err):
			record.ErrorCode = "Timeout"
		}
	}
	if err != nil {
		record.ErrorMessage = err.Error()
	}
	if err := e.update(record); err != nil {
		slog.Error("control terminal audit update failed", "exec_id", record.ExecID,
			"status", record.Status, "error", err)
	}
}

func (e *Engine) update(record Execution) error {
	if err := e.audit.Update(cloneExecution(record)); err != nil {
		return fmt.Errorf("%w: %w", ErrStorageUnavailable, err)
	}
	return nil
}

func (e *Engine) runStep(record *Execution, channel string, s step, cleanup bool) error {
	ctx := e.ctx
	window := s.confirmWindow
	if s.kind == "modbus_read" {
		window = s.readWindow
	}
	if window > 0 && (s.kind == "read_back" || s.kind == "modbus_read") {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, window)
		defer cancel()
	}
	for attempt := 1; ; attempt++ {
		started := time.Now()
		result, err := e.attempt(ctx, record.DeviceID, channel, s)
		audit := StepResult{
			StepID: s.id, Type: s.kind, Cleanup: cleanup, StartedAt: started,
			FinishedAt: time.Now(), Status: StatusSucceeded,
			RawTXHex: hex.EncodeToString(result.RawTX), RawRXHex: hex.EncodeToString(result.RawRX),
		}
		if s.kind == "read_back" || s.kind == "modbus_read" {
			audit.Attempt = attempt
		}
		if s.kind == "modbus_read" && err == nil {
			audit.ReadFields, err = s.decodeRead(result.Response)
		}
		retryRead := s.kind == "modbus_read" && attempt <= s.readRetries && isReadTimeout(err)
		if err != nil {
			err = fmt.Errorf("step %q: %w", s.id, err)
			audit.Status = StatusFailed
			audit.Error = err.Error()
		}
		if errors.Is(err, ErrUnknownTimeout) {
			// The caller persists the step and terminal status together.
			audit.Status = StatusUnknownTimeout
			record.Steps = append(record.Steps, audit)
			return err
		}
		record.Steps = append(record.Steps, audit)
		if auditErr := e.update(*record); auditErr != nil {
			return errors.Join(err, auditErr)
		}
		retryConfirmation := s.kind == "read_back" && s.retryConfirmation(attempt)
		if err == nil || ctx.Err() != nil || (!retryRead && !retryConfirmation) {
			return err
		}
		if retryConfirmation && s.confirmWindow > 0 {
			interval := min(100*time.Millisecond, max(time.Millisecond, s.confirmWindow/4))
			if waitErr := wait(ctx, interval); waitErr != nil {
				return errors.Join(err, waitErr)
			}
		}
	}
}

func isReadTimeout(err error) bool {
	var timeout interface{ Timeout() bool }
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded) ||
		(errors.As(err, &timeout) && timeout.Timeout())
}

func (s step) decodeRead(response modbus.Response) ([]ReadFieldResult, error) {
	if response.Function != s.request.Function || len(response.Data) != int(s.request.Quantity)*2 {
		return nil, fmt.Errorf("invalid register read response")
	}
	task := config.Task{
		ID: s.id, FunctionCode: int(s.request.Function),
		StartAddress: int(s.request.Address), Quantity: int(s.request.Quantity),
	}
	fields := make([]ReadFieldResult, 0, len(s.readFields))
	var decodeErr error
	for _, field := range s.readFields {
		raw, value, err := point.Decode(field, task, response.Data)
		decoded := ReadFieldResult{ID: field.ID, Name: field.Name, Unit: field.Unit, Raw: raw, Value: value}
		if err != nil {
			decoded.Error = err.Error()
			if decodeErr == nil {
				decodeErr = fmt.Errorf("decode field %q: %w", field.ID, err)
			}
		} else if len(field.EnumMap) > 0 {
			decoded.Label = field.EnumMap[fmt.Sprint(raw)]
		}
		fields = append(fields, decoded)
	}
	return fields, decodeErr
}

func (s step) retryConfirmation(attempt int) bool {
	if s.confirmWindow > 0 && s.confirmRetries == 0 {
		return true
	}
	return attempt <= s.confirmRetries
}

func (e *Engine) attempt(ctx context.Context, device, channel string, s step) (modbus.TransactionResult, error) {
	var result modbus.TransactionResult
	if err := ctx.Err(); err != nil {
		return result, err
	}
	switch s.kind {
	case "delay":
		return result, wait(ctx, s.delay)
	case "check_point":
		return result, rule.MatchSnapshotConditions(s.condition, e.points.Snapshot())
	}

	results := make(chan modbus.TransactionResult, 1)
	err := e.scheduler.Submit(ctx, scheduler.SubmitRequest{
		ChannelID: channel, DeviceID: device, Kind: scheduler.JobControl, Priority: scheduler.PriorityControl,
		Request: s.request, Timeout: s.timeout, NoRetry: true, JobContext: ctx, ResultCh: results,
	})
	if err != nil {
		return result, err
	}
	// Wait for transport evidence even on cancellation, which may race a send.
	result = <-results
	if result.Err != nil {
		if !result.MayHaveSent {
			result.RawTX = nil // The pre-encoded frame was never sent.
		}
		if result.MayHaveSent && s.kind == "modbus_write" {
			return result, fmt.Errorf("%w: %w", ErrUnknownTimeout, result.Err)
		}
		return result, result.Err
	}
	if result.Response.ExceptionCode != 0 {
		return result, fmt.Errorf("%w 0x%02x", errDeviceException, result.Response.ExceptionCode)
	}
	if s.kind == "read_back" {
		address := int(s.request.Address)
		actual, _, err := point.Decode(
			config.Point{Address: address, DataType: s.dataType},
			config.Task{StartAddress: address, Quantity: int(s.request.Quantity), FunctionCode: int(s.request.Function)},
			result.Response.Data,
		)
		if err != nil {
			return result, fmt.Errorf("decode read-back: %w", err)
		}
		if actual != s.expected {
			return result, fmt.Errorf("read-back got %v, expected %v", actual, s.expected)
		}
	}
	return result, nil
}

func wait(ctx context.Context, duration time.Duration) error {
	if duration > 0 {
		timer := time.NewTimer(duration)
		defer timer.Stop()
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
	}
	return ctx.Err()
}
