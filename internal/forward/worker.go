package forward

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/control"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

const (
	defaultBatchSize       = 50
	defaultRetryMin        = time.Second
	defaultRetryMax        = time.Minute
	defaultMaxPayloadBytes = 65536
	defaultPeriodicMS      = 5000
	minSendTimeout         = 5 * time.Second
	onChangeDebounce       = 50 * time.Millisecond
	quotaInterval          = 30 * time.Second
	idlePollInterval       = 250 * time.Millisecond

	triggerPeriodic = "periodic"
	triggerOnChange = "on_change"
)

var msgFallback atomic.Uint64

type queueSettings struct {
	mode            string
	interval        time.Duration
	batchSize       int
	retryMin        time.Duration
	retryMax        time.Duration
	sendTimeout     time.Duration
	maxPayloadBytes int
	maxItems        int
	maxBytes        int64
	globalMaxBytes  int64
}

// resolveSettings validates one target and fills contract defaults.
func resolveSettings(target config.ForwardTarget, globalMaxBytes int64) (queueSettings, error) {
	if target.ID == "" {
		return queueSettings{}, errors.New("forward: target ID is required")
	}
	if target.Format != "" && target.Format != "json_default" {
		return queueSettings{}, fmt.Errorf("forward: target %q format %q is not supported", target.ID, target.Format)
	}
	queue := target.Queue
	if queue.BatchSize < 0 || queue.RetryMinMS < 0 || queue.RetryMaxMS < 0 ||
		queue.MaxPayloadBytes < 0 || queue.MaxItems < 0 || queue.MaxBytes < 0 {
		return queueSettings{}, fmt.Errorf("forward: target %q queue settings cannot be negative", target.ID)
	}
	settings := queueSettings{
		batchSize:       queue.BatchSize,
		retryMin:        time.Duration(queue.RetryMinMS) * time.Millisecond,
		retryMax:        time.Duration(queue.RetryMaxMS) * time.Millisecond,
		maxPayloadBytes: queue.MaxPayloadBytes,
		maxItems:        queue.MaxItems,
		maxBytes:        queue.MaxBytes,
		globalMaxBytes:  globalMaxBytes,
	}
	if settings.batchSize == 0 {
		settings.batchSize = defaultBatchSize
	}
	if settings.retryMin == 0 {
		settings.retryMin = defaultRetryMin
	}
	if settings.retryMax == 0 {
		settings.retryMax = defaultRetryMax
	}
	if settings.retryMax < settings.retryMin {
		return queueSettings{}, fmt.Errorf("forward: target %q retry_max_ms is less than retry_min_ms", target.ID)
	}
	if settings.maxPayloadBytes == 0 {
		settings.maxPayloadBytes = defaultMaxPayloadBytes
	}
	settings.sendTimeout = minSendTimeout
	if settings.retryMax > settings.sendTimeout {
		settings.sendTimeout = settings.retryMax
	}

	switch target.Trigger.Mode {
	case "", triggerPeriodic:
		settings.mode = triggerPeriodic
		intervalMS := target.Trigger.IntervalMS
		if intervalMS < 0 {
			return queueSettings{}, fmt.Errorf("forward: target %q trigger interval_ms cannot be negative", target.ID)
		}
		if intervalMS == 0 {
			intervalMS = defaultPeriodicMS
		}
		settings.interval = time.Duration(intervalMS) * time.Millisecond
	case triggerOnChange, "event":
		settings.mode = triggerOnChange
	default:
		return queueSettings{}, fmt.Errorf("forward: target %q trigger mode %q is not supported", target.ID, target.Trigger.Mode)
	}
	return settings, nil
}

// targetWorker owns one target's producer, consumer and optional downlink
// receiver. Nothing is shared between workers except the storage write pool,
// which serializes writes without sharing failures.
type targetWorker struct {
	target      config.ForwardTarget
	settings    queueSettings
	storage     *storage.Storage
	bus         *event.Bus
	points      *point.Store
	controls    ControlExecutor
	transformer Transformer
	adapter     Adapter
	logger      *slog.Logger
	nodeID      string

	ctx      context.Context
	cancel   context.CancelFunc
	loops    sync.WaitGroup
	receiver sync.WaitGroup

	wake     chan struct{}
	filter   pointFilter
	onChange pointFilter
	lastErr  atomic.Value // string
	enqueued atomic.Uint64
	sent     atomic.Uint64
	dropped  atomic.Uint64
}

func newTargetWorker(parent context.Context, opts Options, target config.ForwardTarget, settings queueSettings,
	adapter Adapter, logger *slog.Logger) (*targetWorker, error) {
	ctx, cancel := context.WithCancel(parent)
	worker := &targetWorker{
		target: target, settings: settings, storage: opts.Storage, bus: opts.Bus, points: opts.Store,
		controls: opts.Controls, transformer: opts.Transformer, adapter: adapter, logger: logger,
		nodeID: opts.Bundle.System.NodeID, ctx: ctx, cancel: cancel,
		wake: make(chan struct{}, 1), filter: newPointFilter(target.Points),
		onChange: newPointFilter(target.Trigger.OnChangePoints),
	}
	worker.lastErr.Store("")
	updates := opts.Bus.SubscribeSnapshots(ctx)
	worker.loops.Add(2)
	go worker.produce(updates)
	go worker.consume()
	if receiver, ok := adapter.(ControlReceiver); ok {
		worker.receiver.Add(1)
		go worker.receiveControl(receiver)
	}
	return worker, nil
}

// Close stops the producer, consumer and downlink receiver. The adapter is
// closed after the send loop exits and before waiting for ReceiveControl,
// which lets an adapter's Close unblock a blocked receiver.
func (w *targetWorker) Close() {
	if w == nil {
		return
	}
	w.cancel()
	w.loops.Wait()
	if err := w.adapter.Close(); err != nil {
		w.logger.Debug("forward adapter close failed", "target", w.target.ID, "error", err)
	}
	w.receiver.Wait()
}

func (w *targetWorker) stats(ctx context.Context) TargetStats {
	backlog, err := w.storage.ForwardTargetBacklog(ctx, w.target.ID)
	if err != nil {
		w.logger.Debug("forward target backlog refresh failed", "target", w.target.ID, "error", err)
	}
	connected := false
	switch a := w.adapter.(type) {
	case *mqttAdapter:
		connected = a.client.IsConnectionOpen()
	case *tcpCustomAdapter:
		a.mu.Lock()
		connected = a.conn != nil && !a.closed
		a.mu.Unlock()
	}
	return TargetStats{
		Connected: connected, BacklogUnavailable: err != nil,
		TargetID: w.target.ID, Backlog: backlog, Enqueued: w.enqueued.Load(),
		Sent: w.sent.Load(), Dropped: w.dropped.Load(), LastError: w.lastError(),
	}
}

func (w *targetWorker) setLastError(message string) { w.lastErr.Store(message) }

func (w *targetWorker) lastError() string {
	value, _ := w.lastErr.Load().(string)
	return value
}

func (w *targetWorker) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// produce maintains the latest configured values and enqueues a payload on
// the periodic tick or a coalesced on_change trigger.
func (w *targetWorker) produce(updates <-chan event.PointBatchEvent) {
	defer w.loops.Done()
	latest := make(map[pointKey]point.PointValue)
	for _, value := range w.points.Snapshot() {
		if w.filter.match(value) {
			latest[pointKey{value.DeviceID, value.PointID}] = value
		}
	}
	var periodic *time.Ticker
	var periodicC <-chan time.Time
	if w.settings.mode == triggerPeriodic {
		periodic = time.NewTicker(w.settings.interval)
		defer periodic.Stop()
		periodicC = periodic.C
	}
	quota := time.NewTicker(quotaInterval)
	defer quota.Stop()
	var debounce *time.Timer
	var debounceC <-chan time.Time
	pending := false
	for {
		select {
		case <-w.ctx.Done():
			if debounce != nil {
				debounce.Stop()
			}
			return
		case batch, open := <-updates:
			if !open {
				return
			}
			triggered := false
			for _, value := range batch.Values {
				if w.filter.match(value) {
					latest[pointKey{value.DeviceID, value.PointID}] = value
				}
				if w.settings.mode != triggerPeriodic && w.triggersOnChange(value) {
					triggered = true
				}
			}
			if triggered {
				// A burst only sets one pending flag; the fixed debounce window
				// bounds how many payloads it can produce.
				pending = true
				if debounceC == nil {
					debounce = time.NewTimer(onChangeDebounce)
					debounceC = debounce.C
				}
			}
		case <-debounceC:
			debounceC = nil
			if pending {
				pending = false
				w.publishLatest(latest)
			}
		case <-periodicC:
			w.publishLatest(latest)
		case <-quota.C:
			w.enforceQuota()
		}
	}
}

func (w *targetWorker) triggersOnChange(value point.PointValue) bool {
	if w.onChange.empty() {
		return w.filter.match(value)
	}
	return w.onChange.match(value)
}

// publishLatest builds the json_default envelope from all configured points.
func (w *targetWorker) publishLatest(latest map[pointKey]point.PointValue) {
	if len(latest) == 0 {
		return
	}
	keys := make([]pointKey, 0, len(latest))
	for key := range latest {
		keys = append(keys, key)
	}
	slices.SortFunc(keys, func(a, b pointKey) int {
		if a.device != b.device {
			return strings.Compare(a.device, b.device)
		}
		return strings.Compare(a.point, b.point)
	})
	now := time.Now()
	msgID := newMsgID(now)
	points := make([]payloadPoint, 0, len(keys))
	for _, key := range keys {
		value := latest[key]
		payload := payloadPoint{
			DeviceID: value.DeviceID, PointID: value.PointID,
			Value: value.EngValue, Quality: string(value.Quality),
		}
		if value.EngValue != nil {
			text := fmt.Sprint(value.EngValue)
			payload.ValueStr = &text
		}
		if !value.SampledAt.IsZero() {
			payload.SampledAt = value.SampledAt.UnixMilli()
		}
		points = append(points, payload)
	}
	data, err := json.Marshal(payloadEnvelope{
		MsgID: msgID, NodeID: w.nodeID, TSMS: now.UnixMilli(), Points: points,
	})
	if err != nil {
		w.dropped.Add(1)
		w.setLastError("payload encoding failed")
		w.logger.Warn("forward payload encode failed", "target", w.target.ID, "error", err)
		return
	}
	w.enqueue(msgID, data, now)
}

func (w *targetWorker) enqueue(msgID string, payload []byte, now time.Time) {
	if len(payload) > w.settings.maxPayloadBytes {
		w.dropped.Add(1)
		w.setLastError("payload exceeds max_payload_bytes")
		w.logger.Warn("forward payload exceeds max_payload_bytes", "target", w.target.ID,
			"bytes", len(payload), "max_bytes", w.settings.maxPayloadBytes)
		return
	}
	if w.target.TransformScriptID != "" && w.transformer != nil {
		transformed, err := w.transformer.Transform(w.ctx, w.target.TransformScriptID, payload)
		if err != nil {
			w.dropped.Add(1)
			w.setLastError("payload transformation failed")
			w.logger.Warn("forward transform failed", "target", w.target.ID,
				"script", w.target.TransformScriptID, "error", err)
			return
		}
		payload = transformed
		if len(payload) > w.settings.maxPayloadBytes {
			w.dropped.Add(1)
			w.setLastError("payload exceeds max_payload_bytes")
			w.logger.Warn("transformed forward payload exceeds max_payload_bytes", "target", w.target.ID,
				"bytes", len(payload), "max_bytes", w.settings.maxPayloadBytes)
			return
		}
	}
	if _, err := w.storage.EnqueueForward(w.ctx, w.target.ID, msgID, payload, now); err != nil {
		if w.ctx.Err() == nil {
			w.dropped.Add(1)
			w.setLastError("queue unavailable")
			w.logger.Warn("forward enqueue failed", "target", w.target.ID, "error", err)
		}
		return
	}
	w.enqueued.Add(1)
	w.signal()
	w.enforceQuota()
}

func (w *targetWorker) enforceQuota() {
	if w.settings.maxItems <= 0 && w.settings.maxBytes <= 0 && w.settings.globalMaxBytes <= 0 {
		return
	}
	evicted, err := w.storage.EnforceForwardQuota(w.ctx, w.target.ID,
		w.settings.maxItems, w.settings.maxBytes, w.settings.globalMaxBytes)
	if err != nil {
		if w.ctx.Err() == nil {
			w.logger.Warn("forward quota enforcement failed", "target", w.target.ID, "error", err)
		}
		return
	}
	if evicted > 0 {
		w.logger.Warn("forward queue quota trimmed oldest messages", "target", w.target.ID, "evicted", evicted)
	}
}

// consume drains this target's queue independently of every other target.
func (w *targetWorker) consume() {
	defer w.loops.Done()
	poll := time.NewTicker(idlePollInterval)
	defer poll.Stop()
	for {
		if w.ctx.Err() != nil {
			return
		}
		if err := w.drain(); err != nil && w.ctx.Err() == nil {
			w.logger.Warn("forward drain failed", "target", w.target.ID, "error", err)
		}
		select {
		case <-w.ctx.Done():
			return
		case <-w.wake:
		case <-poll.C:
		}
	}
}

// drain sends queued rows in FIFO order. A retryable failure stops the batch
// and sleeps the backoff, so a later row is never sent ahead of the failed
// one. A nil Send result is the only reason a row is deleted.
func (w *targetWorker) drain() error {
drainLoop:
	for {
		if w.ctx.Err() != nil {
			return nil
		}
		messages, err := w.storage.FetchForward(w.ctx, w.target.ID, time.Now(), w.settings.batchSize)
		if err != nil {
			return err
		}
		if len(messages) == 0 {
			return nil
		}
		for _, message := range messages {
			if w.ctx.Err() != nil {
				return nil
			}
			sendCtx, cancel := context.WithTimeout(w.ctx, w.settings.sendTimeout)
			sendErr := w.adapter.Send(sendCtx, Message{
				MsgID: message.MsgID, Payload: message.Payload, CreatedAt: message.CreatedAt,
			})
			cancel()
			switch {
			case sendErr == nil:
				if err := w.storage.AckForward(w.ctx, message.ID); err != nil {
					return err
				}
				w.sent.Add(1)
				w.setLastError("")
			case w.ctx.Err() != nil:
				return nil
			case IsPermanent(sendErr):
				if err := w.storage.AckForward(w.ctx, message.ID); err != nil {
					return err
				}
				w.dropped.Add(1)
				w.setLastError(deliveryError(sendErr))
				w.logger.Warn("forward message dropped after permanent error",
					"target", w.target.ID, "msg_id", message.MsgID, "error", deliveryError(sendErr))
			default:
				attempts := message.Attempts + 1
				backoff := w.backoff(message.Attempts)
				next := time.Now().Add(backoff)
				if err := w.storage.RetryForward(w.ctx, message.ID, attempts, next, deliveryError(sendErr)); err != nil {
					return err
				}
				w.setLastError(deliveryError(sendErr))
				w.logger.Warn("forward send failed; backing off", "target", w.target.ID,
					"msg_id", message.MsgID, "attempts", attempts,
					"backoff_ms", backoff.Milliseconds(), "error", deliveryError(sendErr))
				w.sleep(backoff)
				// Refetch immediately so the failed row is retried before any
				// later row and without waiting for the idle poll.
				continue drainLoop
			}
		}
		if len(messages) < w.settings.batchSize {
			return nil
		}
	}
}

// backoff returns retry_min_ms * 2^(previous attempts), capped at
// retry_max_ms.
func (w *targetWorker) backoff(attempts int) time.Duration {
	delay := w.settings.retryMin
	for i := 0; i < attempts && delay < w.settings.retryMax; i++ {
		if delay > w.settings.retryMax/2 {
			return w.settings.retryMax
		}
		delay *= 2
	}
	if delay > w.settings.retryMax {
		return w.settings.retryMax
	}
	return delay
}

func (w *targetWorker) sleep(duration time.Duration) {
	if duration <= 0 {
		return
	}
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-w.ctx.Done():
	case <-timer.C:
	}
}

func (w *targetWorker) receiveControl(receiver ControlReceiver) {
	defer w.receiver.Done()
	if err := receiver.ReceiveControl(w.ctx, w.handleControl); err != nil && w.ctx.Err() == nil {
		w.logger.Warn("forward control receiver stopped", "target", w.target.ID, "error", err)
	}
}

type downlinkControl struct {
	DeviceID          string          `json:"device_id"`
	ControlTemplateID string          `json:"control_template_id"`
	Params            json.RawMessage `json:"params"`
	IdempotencyKey    string          `json:"idempotency_key"`
}

type controlAck struct {
	TargetID     string `json:"target_id"`
	ExecID       string `json:"exec_id"`
	Status       string `json:"status"`
	ErrorCode    string `json:"error_code"`
	ErrorMessage string `json:"error_message"`
	TSMS         int64  `json:"ts_ms"`
}

// handleControl adapts one downlink frame to the control engine. It always
// attempts to produce an ack; a panic is converted into a rejected ack so an
// adapter connection is never taken down by a malformed frame.
func (w *targetWorker) handleControl(ctx context.Context, raw []byte) (ack []byte, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			w.logger.Error("forward control handler panicked", "target", w.target.ID, "panic", recovered)
			ack = w.ack("", string(control.StatusRejected), "InternalError",
				fmt.Sprintf("control handler panic: %v", recovered))
			err = nil
		}
	}()
	request, params, decodeErr := decodeDownlink(raw)
	if decodeErr != nil {
		return w.ack("", string(control.StatusRejected), "InvalidControl", decodeErr.Error()), nil
	}
	if w.controls == nil {
		return w.ack("", string(control.StatusRejected), "ControlsUnavailable", "control engine unavailable"), nil
	}
	execution, execErr := w.controls.Execute(ctx, control.ExecuteRequest{
		IdempotencyKey: request.IdempotencyKey, Source: "forward:" + w.target.ID,
		DeviceID: request.DeviceID, ControlTemplateID: request.ControlTemplateID, Params: params,
	})
	status := string(execution.Status)
	if status == "" {
		status = string(control.StatusRejected)
	}
	code, message := execution.ErrorCode, execution.ErrorMessage
	if execErr != nil {
		if message == "" {
			message = execErr.Error()
		}
		if code == "" {
			code = "ControlError"
		}
	}
	return w.ack(execution.ExecID, status, code, message), nil
}

func decodeDownlink(raw []byte) (downlinkControl, map[string]any, error) {
	var request downlinkControl
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&request); err != nil {
		return request, nil, fmt.Errorf("invalid control frame: %w", err)
	}
	if request.DeviceID == "" || request.ControlTemplateID == "" {
		return request, nil, errors.New("control frame requires device_id and control_template_id")
	}
	params := make(map[string]any)
	trimmed := bytes.TrimSpace(request.Params)
	if len(trimmed) != 0 && !bytes.Equal(trimmed, []byte("null")) {
		paramDecoder := json.NewDecoder(bytes.NewReader(request.Params))
		paramDecoder.UseNumber()
		if err := paramDecoder.Decode(&params); err != nil {
			return request, nil, fmt.Errorf("invalid control params: %w", err)
		}
	}
	return request, params, nil
}

func (w *targetWorker) ack(execID, status, code, message string) []byte {
	data, err := json.Marshal(controlAck{
		TargetID: w.target.ID, ExecID: execID, Status: status, ErrorCode: code,
		ErrorMessage: message, TSMS: time.Now().UnixMilli(),
	})
	if err != nil {
		return []byte(`{"status":"rejected","error_code":"InternalError"}`)
	}
	return data
}

type pointKey struct{ device, point string }

// pointFilter matches globally qualified "<device>.<point>" references and
// tolerates bare point IDs.
type pointFilter struct {
	keys  map[pointKey]struct{}
	local map[string]struct{}
}

func newPointFilter(references []string) pointFilter {
	filter := pointFilter{keys: make(map[pointKey]struct{}), local: make(map[string]struct{})}
	for _, reference := range references {
		if device, point, global := strings.Cut(reference, "."); global && device != "" && point != "" {
			filter.keys[pointKey{device, point}] = struct{}{}
		} else if reference != "" {
			filter.local[reference] = struct{}{}
		}
	}
	return filter
}

func (f pointFilter) match(value point.PointValue) bool {
	if _, ok := f.keys[pointKey{value.DeviceID, value.PointID}]; ok {
		return true
	}
	_, ok := f.local[value.PointID]
	return ok
}

func (f pointFilter) empty() bool { return len(f.keys) == 0 && len(f.local) == 0 }

type payloadPoint struct {
	DeviceID  string  `json:"device_id"`
	PointID   string  `json:"point_id"`
	Value     any     `json:"value"`
	ValueStr  *string `json:"value_str"`
	Quality   string  `json:"quality"`
	SampledAt int64   `json:"sampled_at"`
}

type payloadEnvelope struct {
	MsgID  string         `json:"msg_id"`
	NodeID string         `json:"node_id"`
	TSMS   int64          `json:"ts_ms"`
	Points []payloadPoint `json:"points"`
}

func newMsgID(now time.Time) string {
	var random [8]byte
	if _, err := rand.Read(random[:]); err == nil {
		return fmt.Sprintf("%x-%x", now.UnixNano(), random[:])
	}
	return fmt.Sprintf("%x-%x", now.UnixNano(), msgFallback.Add(1))
}

// Transport errors can contain URLs, headers or response bodies.
func deliveryError(err error) string {
	if strings.Contains(err.Error(), "udp_custom payload of") {
		return "UDP payload exceeds 1400 bytes"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "delivery timeout"
	}
	if IsPermanent(err) {
		return "delivery rejected"
	}
	return "delivery failed"
}
