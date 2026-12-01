package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/diagnostics"
)

const (
	manualTXBodyLimit    = 64 << 10
	sseHeartbeatInterval = 15 * time.Second
)

var (
	// ErrManualInvalid maps to HTTP 400 for a rejected manual transaction.
	ErrManualInvalid = errors.New("api: invalid manual transaction request")
	// ErrManualUnavailable maps to HTTP 503 when the channel or device is not
	// available for a manual transaction.
	ErrManualUnavailable = errors.New("api: manual transaction unavailable")
	// ErrManualTimeout maps to HTTP 504 when the transaction timed out.
	ErrManualTimeout = errors.New("api: manual transaction timed out")
	// ErrManualInternal maps to HTTP 500 for an unexpected service failure.
	ErrManualInternal = errors.New("api: manual transaction failed")
)

// ManualTXRequest is one manually submitted Modbus transaction.
type ManualTXRequest struct {
	ChannelID    string `json:"channel_id"`
	DeviceID     string `json:"device_id"`
	SlaveID      uint8  `json:"slave_id"`
	FunctionCode uint8  `json:"function_code"`
	Address      uint16 `json:"address"`
	Quantity     uint16 `json:"quantity"`
	DataHex      string `json:"data_hex,omitempty"`
}

// ManualTXResult reports the outcome of a manual transaction.
type ManualTXResult struct {
	SlaveID       uint8   `json:"slave_id"`
	FunctionCode  uint8   `json:"function_code"`
	ExceptionCode uint8   `json:"exception_code"`
	DataHex       string  `json:"data_hex,omitempty"`
	DurationMS    float64 `json:"duration_ms"`
	RawTXHex      string  `json:"raw_tx_hex,omitempty"`
	RawRXHex      string  `json:"raw_rx_hex,omitempty"`
}

// ManualTXService executes manual transactions through the channel scheduler.
// Implementations must enforce NoRetry for write function codes and record
// their audit entry.
type ManualTXService interface {
	ManualTX(ctx context.Context, req ManualTXRequest) (ManualTXResult, error)
}

// DiagHandlers serves the live diagnostics stream, on-demand capture endpoints
// and manual transaction submission.
type DiagHandlers struct {
	Ring    *diagnostics.RingBuffer
	Capture *diagnostics.CaptureManager
	Manual  ManualTXService
}

// NewDiagHandlers builds diagnostics handlers. Ring may be nil only if no
// handler that needs it is invoked; Capture and Manual may be nil to report
// their respective endpoints as unavailable.
func NewDiagHandlers(ring *diagnostics.RingBuffer, capture *diagnostics.CaptureManager, manual ManualTXService) *DiagHandlers {
	return &DiagHandlers{Ring: ring, Capture: capture, Manual: manual}
}

// Stream serves GET /api/v1/diagnostics/frames/stream as standard-library SSE.
func (h *DiagHandlers) Stream(w http.ResponseWriter, r *http.Request) {
	if h.Ring == nil {
		writeError(w, http.StatusServiceUnavailable, "DIAGNOSTICS_UNAVAILABLE", "diagnostics stream unavailable")
		return
	}
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		invalidQuery(w, "query", "malformed query string")
		return
	}
	filter := diagnostics.Filter{
		ChannelID: query.Get("channel_id"),
		DeviceID:  query.Get("device_id"),
		Result:    diagnostics.Result(query.Get("result")),
	}
	switch filter.Result {
	case "", diagnostics.ResultOK, diagnostics.ResultTimeout, diagnostics.ResultCRCError,
		diagnostics.ResultException, diagnostics.ResultIOError:
	default:
		invalidQuery(w, "result", "unknown diagnostic result")
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "streaming is not supported")
		return
	}

	subscription := h.Ring.Subscribe(r.Context(), filter, diagnostics.DefaultStreamCapacity)
	defer subscription.Close()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	heartbeat := time.NewTicker(sseHeartbeatInterval)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-heartbeat.C:
			if _, err := io.WriteString(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case event, open := <-subscription.C():
			if !open {
				return
			}
			if event.Dropped != 0 {
				data, err := json.Marshal(struct {
					DroppedCount uint64 `json:"dropped_count"`
				}{DroppedCount: event.Dropped})
				if err != nil {
					return
				}
				if _, err := fmt.Fprintf(w, "event: dropped\ndata: %s\n\n", data); err != nil {
					return
				}
			}
			if event.Frame != nil {
				data, err := json.Marshal(event.Frame)
				if err != nil {
					return
				}
				if _, err := fmt.Fprintf(w, "event: frame\ndata: %s\n\n", data); err != nil {
					return
				}
			}
			flusher.Flush()
		}
	}
}

// CaptureStart serves POST /api/v1/diagnostics/capture/start.
func (h *DiagHandlers) CaptureStart(w http.ResponseWriter, r *http.Request) {
	if h.Capture == nil {
		writeError(w, http.StatusServiceUnavailable, "CAPTURE_UNAVAILABLE", "capture service unavailable")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, manualTXBodyLimit)
	decoder := json.NewDecoder(r.Body)
	var req diagnostics.CaptureRequest
	if err := decoder.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid capture request: "+err.Error())
		return
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "request body must contain a single JSON object")
		return
	}
	status, err := h.Capture.Start(req)
	if err != nil {
		switch {
		case errors.Is(err, diagnostics.ErrCaptureActive):
			writeError(w, http.StatusConflict, "CAPTURE_ACTIVE", err.Error())
		case errors.Is(err, diagnostics.ErrCaptureInvalid):
			writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
		case errors.Is(err, diagnostics.ErrCaptureUnavailable):
			writeError(w, http.StatusServiceUnavailable, "CAPTURE_UNAVAILABLE", err.Error())
		default:
			writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "could not start capture")
		}
		return
	}
	writeJSON(w, http.StatusOK, status)
}

// CaptureStop serves POST /api/v1/diagnostics/capture/stop.
func (h *DiagHandlers) CaptureStop(w http.ResponseWriter, _ *http.Request) {
	if h.Capture == nil {
		writeError(w, http.StatusServiceUnavailable, "CAPTURE_UNAVAILABLE", "capture service unavailable")
		return
	}
	status, err := h.Capture.Stop()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "could not stop capture")
		return
	}
	writeJSON(w, http.StatusOK, status)
}

// ManualTX serves POST /api/v1/diagnostics/manual-tx.
func (h *DiagHandlers) ManualTX(w http.ResponseWriter, r *http.Request) {
	if h.Manual == nil {
		writeError(w, http.StatusServiceUnavailable, "MANUAL_UNAVAILABLE", "manual transaction service unavailable")
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, manualTXBodyLimit)
	decoder := json.NewDecoder(r.Body)
	var req ManualTXRequest
	if err := decoder.Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid manual transaction request: "+err.Error())
		return
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "request body must contain a single JSON object")
		return
	}
	if req.SlaveID == 0 || req.SlaveID > 247 {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "slave_id must be between 1 and 247")
		return
	}
	switch req.FunctionCode {
	case 1, 2, 3, 4, 5, 6, 15, 16:
	default:
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "unsupported function_code")
		return
	}
	result, err := h.Manual.ManualTX(r.Context(), req)
	if err != nil {
		writeManualTXError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func writeManualTXError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrManualInvalid):
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", err.Error())
	case errors.Is(err, ErrManualUnavailable):
		writeError(w, http.StatusServiceUnavailable, "MANUAL_UNAVAILABLE", err.Error())
	case errors.Is(err, ErrManualTimeout), errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusGatewayTimeout, "MANUAL_TIMEOUT", "manual transaction timed out")
	case errors.Is(err, context.Canceled):
		writeError(w, http.StatusServiceUnavailable, "MANUAL_UNAVAILABLE", "manual transaction canceled")
	case errors.Is(err, ErrManualInternal):
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", err.Error())
	default:
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "manual transaction failed")
	}
}
