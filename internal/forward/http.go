package forward

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
)

const (
	httpDefaultTimeoutMS   = 10000
	httpMaxResponseBytes   = 64 << 10
	httpErrorBodySnippet   = 256
	defaultHTTPContentType = "application/json"
)

func init() {
	RegisterAdapter("http", newHTTPAdapter)
}

// httpAdapter pushes payloads to one HTTP/HTTPS endpoint. A 2xx response is
// the acknowledgement that lets the worker delete the queue row. Other 4xx
// responses are permanent (the payload is malformed for this endpoint), while
// 5xx, 408, 429, transport failures and timeouts are retried with backoff.
type httpAdapter struct {
	url       string
	method    string
	headers   map[string]string
	client    *http.Client
	transport *http.Transport
	handlerMu sync.RWMutex
	handler   ControlHandler
	closeOnce sync.Once
}

func newHTTPAdapter(target config.ForwardTarget) (Adapter, error) {
	cfg := target.HTTP
	if cfg == nil {
		return nil, errors.New("forward: http configuration is required")
	}
	rawURL := strings.TrimSpace(cfg.URL)
	if rawURL == "" {
		return nil, errors.New("forward: http url is required")
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return nil, fmt.Errorf("forward: invalid http url %q: %w", rawURL, err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("forward: http url must use http or https, got scheme %q", parsed.Scheme)
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("forward: http url %q has no host", rawURL)
	}
	method := strings.ToUpper(strings.TrimSpace(cfg.Method))
	if method == "" {
		method = http.MethodPost
	}
	switch method {
	case http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
	default:
		return nil, fmt.Errorf("forward: http method %q is not supported", cfg.Method)
	}
	if cfg.TimeoutMS < 0 {
		return nil, fmt.Errorf("forward: http timeout_ms cannot be negative, got %d", cfg.TimeoutMS)
	}
	timeoutMS := cfg.TimeoutMS
	if timeoutMS == 0 {
		timeoutMS = httpDefaultTimeoutMS
	}
	headers := make(map[string]string, len(cfg.Headers))
	for key, value := range cfg.Headers {
		headers[key] = value
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	return &httpAdapter{
		url: rawURL, method: method, headers: headers,
		client:    &http.Client{Timeout: time.Duration(timeoutMS) * time.Millisecond, Transport: transport},
		transport: transport,
	}, nil
}

// Send performs one request. The response body is always read (bounded) and
// closed so connections can be reused. A 2xx response may carry a downlink
// control list, which is forwarded to the registered ControlHandler.
func (a *httpAdapter) Send(ctx context.Context, msg Message) error {
	request, err := http.NewRequestWithContext(ctx, a.method, a.url, bytes.NewReader(msg.Payload))
	if err != nil {
		return Permanent(fmt.Errorf("forward: build http request for %s: %w", a.url, err))
	}
	for key, value := range a.headers {
		request.Header.Set(key, value)
	}
	if request.Header.Get("Content-Type") == "" {
		request.Header.Set("Content-Type", defaultHTTPContentType)
	}
	response, err := a.client.Do(request)
	if err != nil {
		// Transport errors and client timeouts are retryable.
		return fmt.Errorf("forward: http request to %s failed: %w", a.url, err)
	}
	// The body is bounded and always drained/closed so connections can be
	// reused. A short read never turns a 2xx acknowledgement into a retry.
	body, _ := io.ReadAll(io.LimitReader(response.Body, httpMaxResponseBytes))
	_ = response.Body.Close()
	status := response.StatusCode
	switch {
	case status >= 200 && status <= 299:
		a.dispatchControls(ctx, body)
		return nil
	case status == http.StatusRequestTimeout || status == http.StatusTooManyRequests:
		return fmt.Errorf("forward: http status %d from %s: %s", status, a.url, bodySnippet(body))
	case status >= 400 && status <= 499:
		return Permanent(fmt.Errorf("forward: http status %d from %s: %s", status, a.url, bodySnippet(body)))
	default:
		// 5xx and any unexpected non-2xx/non-4xx status are retryable.
		return fmt.Errorf("forward: http status %d from %s: %s", status, a.url, bodySnippet(body))
	}
}

func bodySnippet(body []byte) string {
	text := strings.TrimSpace(string(body))
	if len(text) > httpErrorBodySnippet {
		text = text[:httpErrorBodySnippet] + "..."
	}
	return text
}

// httpControlEnvelope is the optional bidirectional response shape:
// {"controls":[{device_id, control_template_id, params, idempotency_key}]}.
type httpControlEnvelope struct {
	Controls []json.RawMessage `json:"controls"`
}

// dispatchControls submits every control item in a 2xx response body to the
// handler registered by ReceiveControl. Acknowledgement bytes and handler
// errors are intentionally ignored: the HTTP response is already the send
// acknowledgement.
func (a *httpAdapter) dispatchControls(ctx context.Context, body []byte) {
	if len(bytes.TrimSpace(body)) == 0 {
		return
	}
	var envelope httpControlEnvelope
	if err := json.Unmarshal(body, &envelope); err != nil || len(envelope.Controls) == 0 {
		return
	}
	a.handlerMu.RLock()
	handler := a.handler
	a.handlerMu.RUnlock()
	if handler == nil {
		return
	}
	for _, raw := range envelope.Controls {
		payload := bytes.Clone(raw)
		if len(bytes.TrimSpace(payload)) == 0 {
			continue
		}
		_, _ = handler(ctx, payload)
	}
}

// ReceiveControl stores the downlink handler. HTTP has no subscription loop,
// so it returns immediately.
func (a *httpAdapter) ReceiveControl(_ context.Context, handler ControlHandler) error {
	if handler == nil {
		return errors.New("forward: http control handler is required")
	}
	a.handlerMu.Lock()
	a.handler = handler
	a.handlerMu.Unlock()
	return nil
}

// Close releases idle connections. It is idempotent.
func (a *httpAdapter) Close() error {
	a.closeOnce.Do(func() {
		a.transport.CloseIdleConnections()
	})
	return nil
}
