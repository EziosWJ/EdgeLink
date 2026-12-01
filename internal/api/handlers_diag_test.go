package api

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/diagnostics"
)

type fakeManualService struct {
	calls   int
	request ManualTXRequest
	result  ManualTXResult
	err     error
}

func (f *fakeManualService) ManualTX(_ context.Context, req ManualTXRequest) (ManualTXResult, error) {
	f.calls++
	f.request = req
	return f.result, f.err
}

type sseEvent struct {
	name string
	data string
}

func TestDiagStreamDeliversFilteredFrames(t *testing.T) {
	ring := diagnostics.NewRingBuffer(16)
	handlers := NewDiagHandlers(ring, nil, nil)
	server := httptest.NewServer(http.HandlerFunc(handlers.Stream))
	t.Cleanup(server.Close)

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet,
		server.URL+"/api/v1/diagnostics/frames/stream?channel_id=ch_a", nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	defer response.Body.Close()
	defer cancel()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("stream status = %d", response.StatusCode)
	}
	for header, want := range map[string]string{
		"Content-Type":      "text/event-stream",
		"Cache-Control":     "no-cache",
		"Connection":        "keep-alive",
		"X-Accel-Buffering": "no",
	} {
		if got := response.Header.Get(header); got != want {
			t.Errorf("%s = %q, want %q", header, got, want)
		}
	}

	// The handler subscribes before flushing headers, so these frames cannot
	// race with subscription setup.
	ring.Record(diagnostics.Attempt{ChannelID: "ch_b", TX: []byte{9}, Result: diagnostics.ResultOK})
	ring.Record(diagnostics.Attempt{ChannelID: "ch_a", TX: []byte{1}, RX: []byte{2}, Result: diagnostics.ResultOK})

	events := make(chan sseEvent, 4)
	go readSSE(response.Body, events)
	for i, want := range []struct {
		direction diagnostics.Direction
		hex       string
	}{
		{direction: diagnostics.DirectionTX, hex: "01"},
		{direction: diagnostics.DirectionRX, hex: "02"},
	} {
		select {
		case event := <-events:
			if event.name != "frame" {
				t.Fatalf("event %d name = %q, data = %q", i, event.name, event.data)
			}
			var frame diagnostics.Frame
			if err := json.Unmarshal([]byte(event.data), &frame); err != nil {
				t.Fatalf("event %d data %q: %v", i, event.data, err)
			}
			if frame.ChannelID != "ch_a" || frame.Direction != want.direction || frame.Hex != want.hex {
				t.Fatalf("event %d frame = %+v", i, frame)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for frame event %d", i)
		}
	}
}

func TestDiagStreamRejectsInvalidFilter(t *testing.T) {
	handlers := NewDiagHandlers(diagnostics.NewRingBuffer(4), nil, nil)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/diagnostics/frames/stream?result=bogus", nil)
	recorder := httptest.NewRecorder()
	handlers.Stream(recorder, req)
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body)
	}
}

func TestManualTXValidation(t *testing.T) {
	service := &fakeManualService{result: ManualTXResult{SlaveID: 7, FunctionCode: 3, DataHex: "0001", DurationMS: 1.5}}
	handlers := NewDiagHandlers(nil, nil, service)

	post := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/diagnostics/manual-tx", strings.NewReader(body))
		recorder := httptest.NewRecorder()
		handlers.ManualTX(recorder, req)
		return recorder
	}
	for _, tc := range []struct {
		name string
		body string
	}{
		{name: "zero slave", body: `{"channel_id":"ch","device_id":"dev","slave_id":0,"function_code":3}`},
		{name: "slave too high", body: `{"channel_id":"ch","device_id":"dev","slave_id":248,"function_code":3}`},
		{name: "unsupported function", body: `{"channel_id":"ch","device_id":"dev","slave_id":1,"function_code":7}`},
		{name: "malformed", body: `{`},
		{name: "trailing object", body: `{"slave_id":1,"function_code":3}{}`},
		{name: "oversized", body: `{"slave_id":1,"function_code":3,"data_hex":"` + strings.Repeat("a", 70<<10) + `"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := post(tc.body)
			if recorder.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, body = %s", recorder.Code, recorder.Body)
			}
		})
	}
	if service.calls != 0 {
		t.Fatalf("service called %d times for invalid requests", service.calls)
	}

	recorder := post(`{"channel_id":"ch","device_id":"dev","slave_id":7,"function_code":3,"address":10,"quantity":2}`)
	if recorder.Code != http.StatusOK {
		t.Fatalf("valid request status = %d, body = %s", recorder.Code, recorder.Body)
	}
	if service.calls != 1 || service.request.SlaveID != 7 || service.request.FunctionCode != 3 ||
		service.request.Address != 10 || service.request.Quantity != 2 {
		t.Fatalf("service request = %+v after %d calls", service.request, service.calls)
	}
	var result ManualTXResult
	if err := json.Unmarshal(recorder.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result != service.result {
		t.Fatalf("result = %+v, want %+v", result, service.result)
	}
}

func TestManualTXErrorMapping(t *testing.T) {
	body := `{"channel_id":"ch","device_id":"dev","slave_id":1,"function_code":3}`
	for _, tc := range []struct {
		name   string
		err    error
		status int
	}{
		{name: "invalid", err: fmt.Errorf("bad request: %w", ErrManualInvalid), status: http.StatusBadRequest},
		{name: "unavailable", err: fmt.Errorf("offline: %w", ErrManualUnavailable), status: http.StatusServiceUnavailable},
		{name: "timeout sentinel", err: fmt.Errorf("no reply: %w", ErrManualTimeout), status: http.StatusGatewayTimeout},
		{name: "deadline", err: context.DeadlineExceeded, status: http.StatusGatewayTimeout},
		{name: "internal sentinel", err: fmt.Errorf("boom: %w", ErrManualInternal), status: http.StatusInternalServerError},
		{name: "unknown", err: errors.New("boom"), status: http.StatusInternalServerError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			handlers := NewDiagHandlers(nil, nil, &fakeManualService{err: tc.err})
			req := httptest.NewRequest(http.MethodPost, "/api/v1/diagnostics/manual-tx", strings.NewReader(body))
			recorder := httptest.NewRecorder()
			handlers.ManualTX(recorder, req)
			if recorder.Code != tc.status {
				t.Fatalf("status = %d, want %d, body = %s", recorder.Code, tc.status, recorder.Body)
			}
			var response errorResponse
			if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
				t.Fatalf("decode error response: %v", err)
			}
			if response.Error.Code == "" || response.Error.Message == "" {
				t.Fatalf("error response = %+v", response)
			}
		})
	}
}

func TestCaptureHandlers(t *testing.T) {
	dir := t.TempDir()
	ring := diagnostics.NewRingBuffer(16)
	capture := diagnostics.NewCaptureManager(dir, ring)
	t.Cleanup(func() { _ = capture.Close() })
	handlers := NewDiagHandlers(ring, capture, nil)

	start := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/diagnostics/capture/start", strings.NewReader(body))
		recorder := httptest.NewRecorder()
		handlers.CaptureStart(recorder, req)
		return recorder
	}

	recorder := start(`{"max_duration_sec":0,"max_size_mb":0}`)
	if recorder.Code != http.StatusOK {
		t.Fatalf("start status = %d, body = %s", recorder.Code, recorder.Body)
	}
	var status diagnostics.CaptureStatus
	if err := json.Unmarshal(recorder.Body.Bytes(), &status); err != nil {
		t.Fatal(err)
	}
	if !status.Active || status.File == "" || filepath.Dir(status.File) != dir {
		t.Fatalf("start status = %+v", status)
	}

	if recorder := start(`{}`); recorder.Code != http.StatusConflict {
		t.Fatalf("second start status = %d, body = %s", recorder.Code, recorder.Body)
	}
	for _, body := range []string{`{"max_duration_sec":-1}`, `{"max_size_mb":-1}`, `{"result":"bogus"}`, `not json`} {
		if recorder := start(body); recorder.Code != http.StatusBadRequest {
			t.Fatalf("start %q status = %d, body = %s", body, recorder.Code, recorder.Body)
		}
	}

	stop := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/diagnostics/capture/stop", nil)
		recorder := httptest.NewRecorder()
		handlers.CaptureStop(recorder, req)
		return recorder
	}
	recorder = stop()
	if recorder.Code != http.StatusOK {
		t.Fatalf("stop status = %d, body = %s", recorder.Code, recorder.Body)
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &status); err != nil {
		t.Fatal(err)
	}
	if status.Active || status.File == "" || status.StoppedReason != "stopped" {
		t.Fatalf("stop status = %+v", status)
	}
	if recorder := stop(); recorder.Code != http.StatusOK {
		t.Fatalf("second stop status = %d, body = %s", recorder.Code, recorder.Body)
	}

	unavailable := NewDiagHandlers(ring, nil, nil)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/diagnostics/capture/start", strings.NewReader(`{}`))
	recorder = httptest.NewRecorder()
	unavailable.CaptureStart(recorder, req)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("capture without manager status = %d", recorder.Code)
	}
	req = httptest.NewRequest(http.MethodPost, "/api/v1/diagnostics/manual-tx", strings.NewReader(`{}`))
	recorder = httptest.NewRecorder()
	unavailable.ManualTX(recorder, req)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("manual tx without service status = %d", recorder.Code)
	}
}

// readSSE parses event/data pairs from an SSE stream until the body closes.
func readSSE(body io.Reader, events chan<- sseEvent) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64<<10), 1<<20)
	var (
		name string
		data []string
	)
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if name != "" || len(data) != 0 {
				events <- sseEvent{name: name, data: strings.Join(data, "\n")}
			}
			name, data = "", nil
			continue
		}
		switch {
		case strings.HasPrefix(line, "event:"):
			name = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			data = append(data, strings.TrimSpace(strings.TrimPrefix(line, "data:")))
		}
	}
}
