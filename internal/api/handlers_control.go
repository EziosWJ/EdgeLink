package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"

	"github.com/EziosWJ/EdgeLink/internal/control"
)

// ControlService admits requests and queries the same control audit store.
type ControlService interface {
	Execute(context.Context, control.ExecuteRequest) (control.Execution, error)
	Get(string) (control.Execution, bool, error)
	// List returns executions in reverse creation order.
	List() ([]control.Execution, error)
}

type controlHandlers struct {
	service ControlService
}

func (h controlHandlers) execute(w http.ResponseWriter, r *http.Request) {
	var body struct {
		DeviceID          string         `json:"device_id"`
		ControlTemplateID string         `json:"control_template_id"`
		Params            map[string]any `json:"params"`
		IdempotencyKey    string         `json:"idempotency_key"`
	}
	decoder := json.NewDecoder(r.Body)
	decoder.UseNumber()
	if err := decoder.Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid control request: "+err.Error())
		return
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "request body must contain a single JSON object")
		return
	}
	if body.DeviceID == "" || body.ControlTemplateID == "" {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "device_id and control_template_id are required")
		return
	}
	record, err := h.service.Execute(r.Context(), control.ExecuteRequest{
		Source: "api", DeviceID: body.DeviceID, ControlTemplateID: body.ControlTemplateID,
		Params: body.Params, IdempotencyKey: body.IdempotencyKey,
	})
	if err != nil {
		writeControlError(w, err)
		return
	}
	w.Header().Set("Location", "/api/v1/controls/"+record.ExecID)
	writeJSON(w, http.StatusAccepted, struct {
		ExecID string         `json:"exec_id"`
		Status control.Status `json:"status"`
	}{ExecID: record.ExecID, Status: record.Status})
}

func (h controlHandlers) get(w http.ResponseWriter, r *http.Request) {
	record, found, err := h.service.Get(r.PathValue("exec_id"))
	if err != nil {
		writeControlStorageError(w)
		return
	}
	if !found {
		writeError(w, http.StatusNotFound, "NOT_FOUND", "control execution not found")
		return
	}
	writeJSON(w, http.StatusOK, record)
}

func (h controlHandlers) list(w http.ResponseWriter, r *http.Request) {
	query, limit, cursor, ok := queryPage(w, r)
	if !ok {
		return
	}
	deviceID, status := query.Get("device_id"), control.Status(query.Get("status"))
	templateID := query.Get("control_template_id")
	switch status {
	case "", control.StatusRejected, control.StatusAccepted, control.StatusRunning,
		control.StatusSucceeded, control.StatusFailed, control.StatusUnknownTimeout:
	default:
		invalidQuery(w, "status", "unknown control status")
		return
	}
	records, err := h.service.List()
	if err != nil {
		writeControlStorageError(w)
		return
	}
	result := page[control.Execution]{Items: make([]control.Execution, 0, min(limit, len(records)))}
	for i, record := range records {
		// Count from the oldest record so new submissions don't shift a cursor.
		position := uint64(len(records) - i)
		if (cursor != 0 && position > cursor) || (deviceID != "" && record.DeviceID != deviceID) ||
			(templateID != "" && record.ControlTemplateID != templateID) || (status != "" && record.Status != status) {
			continue
		}
		if len(result.Items) == limit {
			result.NextCursor = strconv.FormatUint(position, 10)
			result.HasMore = true
			break
		}
		result.Items = append(result.Items, record)
	}
	writeJSON(w, http.StatusOK, result)
}

func writeControlError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, control.ErrInvalidControl), errors.Is(err, control.ErrPrecondition):
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
	case errors.Is(err, control.ErrControlBusy):
		writeError(w, http.StatusConflict, "CONTROL_BUSY", err.Error())
	case errors.Is(err, control.ErrDeviceUnavailable):
		writeError(w, http.StatusServiceUnavailable, "DEVICE_OFFLINE", err.Error())
	case errors.Is(err, control.ErrStorageUnavailable):
		writeControlStorageError(w)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusServiceUnavailable, "CONTROL_UNAVAILABLE", "control admission canceled")
	default:
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "could not submit control")
	}
}

func writeControlStorageError(w http.ResponseWriter) {
	writeError(w, http.StatusServiceUnavailable, "STORAGE_UNAVAILABLE", "control audit storage unavailable")
}
