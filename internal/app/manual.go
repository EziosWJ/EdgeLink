package app

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/api"
	"github.com/EziosWJ/EdgeLink/internal/control"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/scheduler"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

const manualTXWait = 10 * time.Second

type manualAuditEntry struct {
	ChannelID    string `json:"channel_id"`
	DeviceID     string `json:"device_id,omitempty"`
	SlaveID      uint8  `json:"slave_id"`
	FunctionCode uint8  `json:"function_code"`
	Address      uint16 `json:"address"`
	Quantity     uint16 `json:"quantity"`
	DataHex      string `json:"data_hex,omitempty"`
	Result       string `json:"result,omitempty"`
	Error        string `json:"error,omitempty"`
	MayHaveSent  bool   `json:"may_have_sent,omitempty"`
}

func isWriteFunction(fc modbus.FunctionCode) bool {
	switch fc {
	case modbus.FCWriteSingleCoil, modbus.FCWriteSingleRegister,
		modbus.FCWriteMultipleCoils, modbus.FCWriteMultipleRegisters:
		return true
	default:
		return false
	}
}

// ManualTX sends one diagnostic Modbus transaction through the channel
// scheduler. Write function codes never retry and are audited synchronously
// before dispatch; the outcome is recorded after completion.
func (r *Runtime) ManualTX(ctx context.Context, req api.ManualTXRequest) (api.ManualTXResult, error) {
	var result api.ManualTXResult
	if req.SlaveID == 0 || req.SlaveID > 247 {
		return result, fmt.Errorf("%w: slave_id must be in 1..247", api.ErrManualInvalid)
	}
	fc := modbus.FunctionCode(req.FunctionCode)
	write := isWriteFunction(fc)
	switch fc {
	case modbus.FCReadCoils, modbus.FCReadDiscreteInputs, modbus.FCReadHoldingRegisters,
		modbus.FCReadInputRegisters, modbus.FCWriteSingleCoil, modbus.FCWriteSingleRegister,
		modbus.FCWriteMultipleCoils, modbus.FCWriteMultipleRegisters:
	default:
		return result, fmt.Errorf("%w: unsupported function code 0x%02x", api.ErrManualInvalid, req.FunctionCode)
	}
	data, err := hex.DecodeString(req.DataHex)
	if err != nil {
		return result, fmt.Errorf("%w: invalid data_hex: %v", api.ErrManualInvalid, err)
	}
	request := modbus.Request{
		SlaveID: req.SlaveID, Function: fc, Address: req.Address, Quantity: req.Quantity, Data: data,
	}
	if _, err := modbus.EncodePDU(request); err != nil {
		return result, fmt.Errorf("%w: %v", api.ErrManualInvalid, err)
	}
	channelID, deviceID := req.ChannelID, req.DeviceID
	if channelID == "" && deviceID != "" {
		for _, device := range r.CurrentBundle().Devices {
			if device.ID == deviceID {
				channelID = device.ChannelID
				break
			}
		}
	}
	if channelID == "" {
		return result, fmt.Errorf("%w: channel_id or a configured device_id is required", api.ErrManualInvalid)
	}
	submitCtx, cancel := context.WithTimeout(ctx, manualTXWait)
	defer cancel()
	var tx modbus.TransactionResult
	if write {
		if r.Storage == nil {
			return result, fmt.Errorf("%w: audit storage unavailable", api.ErrManualUnavailable)
		}
		entry := manualAuditEntry{
			ChannelID: channelID, DeviceID: deviceID, SlaveID: req.SlaveID,
			FunctionCode: req.FunctionCode, Address: req.Address, Quantity: req.Quantity,
			DataHex: req.DataHex, Result: "requested",
		}
		if err := r.recordManualAudit(submitCtx, channelID, entry); err != nil {
			return result, fmt.Errorf("%w: audit storage unavailable: %w", api.ErrManualUnavailable, err)
		}
		tx, err = r.Controls.ManualWrite(submitCtx, channelID, deviceID, request)
		entry.Result, entry.MayHaveSent = "completed", tx.MayHaveSent
		switch {
		case err != nil:
			entry.Result, entry.Error = "failed", err.Error()
		case tx.Err != nil:
			entry.Result, entry.Error = "failed", tx.Err.Error()
		case tx.Response.ExceptionCode != 0:
			entry.Result = fmt.Sprintf("exception:0x%02x", tx.Response.ExceptionCode)
		}
		if auditErr := r.recordManualAudit(context.WithoutCancel(ctx), channelID, entry); auditErr != nil {
			r.logger.Warn("record manual TX outcome", "channel_id", channelID, "error", auditErr)
		}
	} else {
		results := make(chan modbus.TransactionResult, 1)
		err = r.Scheduler.Submit(submitCtx, scheduler.SubmitRequest{
			ChannelID: channelID, DeviceID: deviceID, Kind: scheduler.JobManual,
			Priority: scheduler.PriorityManual, Request: request, ResultCh: results,
		})
		if err == nil {
			select {
			case tx = <-results:
			case <-submitCtx.Done():
				return result, fmt.Errorf("%w: %w", api.ErrManualTimeout, submitCtx.Err())
			}
		}
	}
	if err != nil {
		switch {
		case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
			return result, fmt.Errorf("%w: %w", api.ErrManualTimeout, err)
		case errors.Is(err, control.ErrControlBusy), errors.Is(err, control.ErrStorageUnavailable),
			errors.Is(err, scheduler.ErrUnknownChannel), errors.Is(err, scheduler.ErrLinkDown),
			errors.Is(err, scheduler.ErrDeviceOffline), errors.Is(err, scheduler.ErrQueueFull):
			return result, fmt.Errorf("%w: %w", api.ErrManualUnavailable, err)
		default:
			return result, fmt.Errorf("%w: %w", api.ErrManualInvalid, err)
		}
	}
	result = api.ManualTXResult{
		SlaveID: req.SlaveID, FunctionCode: req.FunctionCode,
		ExceptionCode: tx.Response.ExceptionCode, DataHex: hex.EncodeToString(tx.Response.Data),
		DurationMS: float64(tx.Duration) / float64(time.Millisecond),
		RawTXHex:   hex.EncodeToString(tx.RawTX), RawRXHex: hex.EncodeToString(tx.RawRX),
	}
	if tx.Err != nil {
		if errors.Is(tx.Err, context.DeadlineExceeded) || errors.Is(tx.Err, context.Canceled) {
			return result, fmt.Errorf("%w: %v", api.ErrManualTimeout, tx.Err)
		}
		return result, fmt.Errorf("%w: %v", api.ErrManualUnavailable, tx.Err)
	}
	return result, nil
}

func (r *Runtime) recordManualAudit(ctx context.Context, channelID string, entry manualAuditEntry) error {
	message, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	_, err = r.Storage.RecordFault(ctx, storage.FaultEvent{
		TSMS: time.Now().UnixMilli(), EntityType: "manual_tx", EntityID: channelID,
		EventType: "write", Severity: "info", Message: string(message),
	})
	return err
}
