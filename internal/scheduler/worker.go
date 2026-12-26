package scheduler

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/diagnostics"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/transport"
)

type taskKey struct{ device, task string }

type taskState struct {
	device   *deviceState
	request  SubmitRequest
	interval time.Duration
	enabled  bool
	due      time.Time
}

// linkConn identifies hard serial I/O errors that leave the T03 serial
// handle open. Protocol validation errors never pass through these methods.
type linkConn struct {
	transport.Conn
	failed bool
	wrote  bool // The transport confirmed a complete write for this attempt.
}

func (c *linkConn) FlushInput() error {
	return c.record(c.Conn.FlushInput())
}

func (c *linkConn) WriteFrame(ctx context.Context, data []byte, timeout time.Duration) (bool, error) {
	sent, err := transport.WriteFrame(ctx, c.Conn, data, timeout)
	c.wrote = err == nil
	return sent, c.record(err)
}

func (c *linkConn) Read(data []byte, deadline time.Time) (int, error) {
	n, err := c.Conn.Read(data, deadline)
	return n, c.record(err)
}

func (c *linkConn) record(err error) error {
	var timeout interface{ Timeout() bool }
	if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, os.ErrDeadlineExceeded) &&
		!(errors.As(err, &timeout) && timeout.Timeout()) {
		c.failed = true
	}
	return err
}

type worker struct {
	ctx                 context.Context
	cancel              context.CancelFunc
	done                chan struct{}
	conn                *linkConn
	executor            *modbus.Executor
	diagnostics         *diagnostics.RingBuffer
	onTaskResult        func(TaskResult)
	onCommunicationLoss func(CommunicationLoss)
	onDeviceRecovered   func(DeviceRecovery)
	timing              Timing
	wake                chan struct{}

	mu          sync.Mutex
	queue       jobQueue
	metrics     ChannelMetrics
	tasks       map[taskKey]*taskState
	devices     []*deviceState
	deviceByID  map[string]*deviceState
	highRun     int
	controlTurn map[string]uint64
	turn        uint64

	// Only the worker goroutine touches connection and transaction timing.
	nextTx      time.Time
	nextConnect time.Time
	backoff     time.Duration
}

func newWorker(ctx context.Context, cfg ChannelConfig) (*worker, error) {
	timing := DefaultTiming()
	if cfg.Timing != nil {
		timing = *cfg.Timing
	}
	if timing.InterTxGap < 0 || timing.TransactionTimeout <= 0 || timing.ReadRetries < 0 || timing.ReadRetries > 5 ||
		timing.OfflineFailThreshold <= 0 || timing.OfflineProbeInterval <= 0 ||
		timing.ReconnectBackoffMin <= 0 || timing.ReconnectBackoffMax < timing.ReconnectBackoffMin {
		return nil, fmt.Errorf("invalid timing")
	}
	conn := &linkConn{Conn: cfg.Conn}
	ring := cfg.Diagnostics
	if ring == nil {
		ring = diagnostics.NewRingBuffer(0)
	}
	w := &worker{
		ctx:                 ctx,
		done:                make(chan struct{}),
		conn:                conn,
		executor:            modbus.NewExecutor(conn),
		diagnostics:         ring,
		onTaskResult:        cfg.OnTaskResult,
		onCommunicationLoss: cfg.OnCommunicationLoss,
		onDeviceRecovered:   cfg.OnDeviceRecovered,
		timing:              timing,
		wake:                make(chan struct{}, 1),
		tasks:               make(map[taskKey]*taskState),
		deviceByID:          make(map[string]*deviceState, len(cfg.Devices)),
		backoff:             timing.ReconnectBackoffMin,
	}
	now := time.Now()
	for _, device := range cfg.Devices {
		if device.ID == "" || w.deviceByID[device.ID] != nil {
			return nil, fmt.Errorf("missing or duplicate device ID %q", device.ID)
		}
		d := &deviceState{id: device.ID, health: DeviceHealth{State: Online}}
		w.devices = append(w.devices, d)
		w.deviceByID[d.id] = d
		for _, cfgTask := range device.Tasks {
			key := taskKey{d.id, cfgTask.ID}
			if cfgTask.ID == "" || w.tasks[key] != nil || cfgTask.Interval < 0 || cfgTask.Timeout < 0 ||
				!isRead(cfgTask.Request.Function) {
				return nil, fmt.Errorf("invalid or duplicate task %q for device %q", cfgTask.ID, d.id)
			}
			if _, err := modbus.EncodePDU(cfgTask.Request); err != nil {
				return nil, fmt.Errorf("task %q for device %q: %w", cfgTask.ID, d.id, err)
			}
			task := &taskState{
				device: d,
				request: SubmitRequest{
					ChannelID: cfg.ID, DeviceID: d.id, TaskID: cfgTask.ID,
					Kind: JobPoll, Priority: PriorityEvent, Request: cfgTask.Request,
					Timeout: cfgTask.Timeout, ResultCh: cfgTask.ResultCh,
					configuredTask: true,
				},
				interval: cfgTask.Interval, enabled: cfgTask.Enabled, due: now,
			}
			d.tasks = append(d.tasks, task)
			w.tasks[key] = task
		}
	}
	return w, nil
}

func (w *worker) signal() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *worker) enqueue(ctx context.Context, req SubmitRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := w.ctx.Err(); err != nil {
		return err
	}
	if req.Kind == JobPoll {
		if d := w.deviceByID[req.DeviceID]; d != nil && !d.available() {
			return ErrDeviceOffline
		}
		if task := w.tasks[taskKey{req.DeviceID, req.TaskID}]; task != nil && !task.enabled {
			return ErrTaskDisabled
		}
	}
	if req.Kind == JobControl && req.JobContext != nil && !w.metrics.Connected {
		return ErrLinkDown
	}
	job := queuedJob{request: req, added: time.Now()}
	if req.JobContext != nil {
		if err := req.JobContext.Err(); err != nil {
			return err
		}
		job.stopCancellation = new(func() bool)
		*job.stopCancellation = context.AfterFunc(req.JobContext, func() {
			w.mu.Lock()
			defer w.mu.Unlock()
			for i := 0; i < w.queue.size; i++ {
				if w.queue.jobs[i].stopCancellation == job.stopCancellation {
					deliver(w.queue.take(i), modbus.TransactionResult{Err: req.JobContext.Err()})
					break
				}
			}
		})
	}
	if !w.queue.push(job) {
		if job.stopCancellation != nil {
			(*job.stopCancellation)()
		}
		if req.Priority == PriorityNormal || req.Priority == PriorityEvent {
			w.metrics.Dropped++
		}
		return ErrQueueFull
	}
	w.signal()
	return nil
}

func (w *worker) setTaskEnabled(key taskKey, enabled bool) error {
	if err := w.ctx.Err(); err != nil {
		return err
	}
	task := w.tasks[key]
	if task == nil {
		return ErrUnknownTask
	}
	if task.enabled == enabled {
		return nil
	}
	task.enabled = enabled
	task.request.taskGeneration++
	if enabled {
		task.due = time.Now()
	} else {
		w.discardPolls(key.device, key.task, ErrTaskDisabled)
	}
	w.signal()
	return nil
}

func (w *worker) taskCurrent(key taskKey, generation uint64) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	task := w.tasks[key]
	return task != nil && task.enabled && task.request.taskGeneration == generation
}

func (w *worker) discardPolls(device, task string, err error) {
	for i := 0; i < w.queue.size; {
		req := w.queue.jobs[i].request
		if req.Kind == JobPoll && req.DeviceID == device && (task == "" || req.TaskID == task) {
			deliver(w.queue.take(i), modbus.TransactionResult{Err: err})
		} else {
			i++
		}
	}
}

// scheduled finds the earliest eligible periodic read and probe. Deadlines
// live on configured tasks, so missed periods never accumulate queue entries.
func (w *worker) scheduled(now time.Time) (poll, probe *taskState, next time.Time) {
	for _, d := range w.devices {
		if !d.available() {
			for _, task := range d.tasks {
				if !task.enabled {
					continue
				}
				if d.nextProbe.After(now) {
					next = earlier(next, d.nextProbe)
				} else if probe == nil || d.nextProbe.Before(probe.device.nextProbe) {
					probe = task
				}
				break
			}
			continue
		}
		for _, task := range d.tasks {
			if !task.enabled || task.interval == 0 {
				continue
			}
			if task.due.After(now) {
				next = earlier(next, task.due)
			} else if poll == nil || task.due.Before(poll.due) {
				poll = task
			}
		}
	}
	return poll, probe, next
}

func (w *worker) nextJob(now time.Time) (SubmitRequest, time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	poll, probe, next := w.scheduled(now)
	var best *queuedJob
	var index int
	if w.queue.size != 0 {
		index = w.queue.best()
		// Select the least recently served device within the control class.
		// A device's own steps keep submission order.
		if w.queue.jobs[index].request.Kind == JobControl {
			for i := index + 1; i < w.queue.size; i++ {
				a, b := w.queue.jobs[index].request, w.queue.jobs[i].request
				if b.Kind == JobControl && a.Priority == b.Priority && w.controlTurn[b.DeviceID] < w.controlTurn[a.DeviceID] {
					index = i
				}
			}
		}
		best = &w.queue.jobs[index]
	}
	if poll != nil && (w.highRun >= highQuota || best == nil ||
		best.request.Priority > PriorityNormal ||
		(best.request.Priority == PriorityNormal && !best.added.Before(poll.due))) {
		poll.due = now.Add(poll.interval)
		req := poll.request
		req.Priority = PriorityNormal
		w.highRun = 0
		return req, time.Time{}
	}
	if best != nil {
		req := w.queue.take(index)
		if req.Kind == JobControl {
			if w.controlTurn == nil {
				w.controlTurn = make(map[string]uint64)
			}
			w.turn++
			w.controlTurn[req.DeviceID] = w.turn
		}
		if req.Priority >= PriorityNormal {
			w.highRun = 0
		} else if w.highRun < highQuota {
			w.highRun++
		}
		return req, time.Time{}
	}
	if probe != nil {
		probe.device.health.State = Probing
		req := probe.request
		req.Kind, req.Priority = JobProbe, PriorityProbe
		w.highRun = 0
		return req, time.Time{}
	}
	return SubmitRequest{}, next
}

func earlier(a, b time.Time) time.Time {
	if a.IsZero() || b.Before(a) {
		return b
	}
	return a
}

func (w *worker) run() {
	defer close(w.done)
	defer w.shutdown()
	w.setConnected(w.conn.IsOpen())
	for w.waitUntil(w.nextTx) {
		if !w.connect() {
			continue
		}
		req, next := w.nextJob(time.Now())
		if req.Kind != "" {
			w.execute(req)
			continue
		}
		var timer *time.Timer
		var due <-chan time.Time
		if !next.IsZero() {
			timer = time.NewTimer(time.Until(next))
			due = timer.C
		}
		select {
		case <-w.ctx.Done():
		case <-w.wake:
		case <-due:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

func (w *worker) waitUntil(at time.Time) bool {
	if delay := time.Until(at); delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-w.ctx.Done():
			return false
		case <-timer.C:
		}
	}
	return w.ctx.Err() == nil
}

func (w *worker) connect() bool {
	if w.conn.IsOpen() {
		return true
	}
	if !w.waitUntil(w.nextConnect) {
		return false
	}
	if err := w.conn.Open(w.ctx); err != nil {
		w.deferReconnect(time.Now())
		return false
	}
	w.setConnected(true)
	w.nextConnect = time.Time{}
	w.backoff = w.timing.ReconnectBackoffMin
	return true
}

func (w *worker) setConnected(connected bool) {
	w.mu.Lock()
	w.metrics.Connected = connected
	w.mu.Unlock()
}

func (w *worker) deferReconnect(now time.Time) {
	w.nextConnect = now.Add(w.backoff)
	w.backoff += min(w.backoff, w.timing.ReconnectBackoffMax-w.backoff)
}

func (w *worker) execute(req SubmitRequest) {
	ctx := w.ctx
	if req.JobContext != nil {
		jobCtx, cancel := context.WithCancel(req.JobContext)
		defer cancel()
		stop := context.AfterFunc(w.ctx, cancel)
		defer stop()
		ctx = jobCtx
	}
	timeout := req.Timeout
	if timeout == 0 {
		timeout = w.timing.TransactionTimeout
	}
	retries := 0
	if isRead(req.Request.Function) && !req.NoRetry && req.Kind != JobProbe {
		retries = w.timing.ReadRetries
	}

	var result modbus.TransactionResult
	var sampledAt time.Time
	disconnected := false
	for attempt := 0; attempt <= retries; attempt++ {
		if w.ctx.Err() != nil || ctx.Err() != nil || (attempt > 0 && (!w.waitUntil(w.nextTx) || !w.connect())) {
			break
		}
		if req.configuredTask && !w.taskCurrent(taskKey{req.DeviceID, req.TaskID}, req.taskGeneration) {
			if sampledAt.IsZero() {
				result.Err = ErrTaskDisabled
			}
			break
		}
		w.conn.failed = false
		w.conn.wrote = false
		result = w.executor.Execute(ctx, req.Request, timeout)
		if w.conn.failed && w.conn.Mode() == transport.ModeRTU {
			_ = w.conn.Close()
		}
		now := time.Now()
		sampledAt = now
		w.nextTx = now.Add(w.timing.InterTxGap)
		capture := w.diagnosticAttempt(req, result, now)
		w.diagnostics.Record(capture)
		connected := w.conn.IsOpen()
		if !connected {
			w.deferReconnect(now)
		}
		w.mu.Lock()
		w.metrics.Connected = connected
		if !connected {
			for i := 0; i < w.queue.size; {
				queued := w.queue.jobs[i].request
				if queued.Kind == JobControl && queued.JobContext != nil {
					deliver(w.queue.take(i), modbus.TransactionResult{Err: ErrLinkDown})
				} else {
					i++
				}
			}
		}
		w.metrics.Transactions++
		if attempt > 0 {
			w.metrics.Retries++
		}
		if len(capture.TX) > 0 || len(capture.RX) > 0 {
			if capture.Result == diagnostics.ResultOK {
				w.metrics.LastSuccessAt = now
				w.metrics.ConsecutiveFailures = 0
			} else {
				w.metrics.ConsecutiveFailures++
			}
		}
		w.mu.Unlock()
		if !connected && w.ctx.Err() == nil {
			disconnected = true
			if w.onCommunicationLoss != nil {
				w.onCommunicationLoss(CommunicationLoss{ChannelID: req.ChannelID, At: now})
			}
		}
		if result.Err == nil {
			break
		}
	}

	if sampledAt.IsZero() && result.Err == nil {
		result.Err = ctx.Err()
		if result.Err == nil {
			result.Err = w.ctx.Err()
		}
	}
	var offline, becameOffline, recovered bool
	w.mu.Lock()
	if d := w.deviceByID[req.DeviceID]; d != nil && sampledAt.IsZero() && req.Kind == JobProbe {
		// The worker reserved a probe but never attempted it.
		d.health.State = Offline
	} else if d != nil && !sampledAt.IsZero() && w.ctx.Err() == nil {
		wasAvailable := d.available()
		d.record(result, time.Now(), w.timing)
		offline = !d.available()
		becameOffline = wasAvailable && offline
		recovered = !wasAvailable && d.available()
		if offline {
			w.discardPolls(d.id, "", ErrDeviceOffline)
		}
	}
	w.mu.Unlock()
	if becameOffline && w.onCommunicationLoss != nil {
		w.onCommunicationLoss(CommunicationLoss{ChannelID: req.ChannelID, DeviceID: req.DeviceID, At: sampledAt})
	}
	if recovered && w.onDeviceRecovered != nil {
		w.onDeviceRecovered(DeviceRecovery{ChannelID: req.ChannelID, DeviceID: req.DeviceID, At: sampledAt})
	}
	if w.onTaskResult != nil && req.configuredTask && !sampledAt.IsZero() && (result.Err == nil || w.ctx.Err() == nil) {
		w.onTaskResult(TaskResult{
			ChannelID: req.ChannelID, DeviceID: req.DeviceID, TaskID: req.TaskID,
			SampledAt: sampledAt, Result: result,
			CommunicationLost: result.Err != nil && (disconnected || offline),
			worker:            w,
			taskGeneration:    req.taskGeneration,
		})
	}
	deliver(req, result)
}

func (w *worker) diagnosticAttempt(req SubmitRequest, result modbus.TransactionResult, now time.Time) diagnostics.Attempt {
	attempt := diagnostics.Attempt{
		Timestamp: now, ChannelID: req.ChannelID, DeviceID: req.DeviceID, TaskID: req.TaskID,
		Mode: string(w.conn.Mode()), RX: result.RawRX, Duration: result.Duration,
		Result: diagnostics.Result(result.Status()),
	}
	if w.conn.wrote {
		attempt.TX = result.RawTX
	}
	if result.Err != nil {
		attempt.ErrorMsg = result.Err.Error()
	}
	return attempt
}

func (w *worker) shutdown() {
	_ = w.conn.Close()
	w.mu.Lock()
	defer w.mu.Unlock()
	w.metrics.Connected = false
	for w.queue.size > 0 {
		deliver(w.queue.take(0), modbus.TransactionResult{Err: w.ctx.Err()})
	}
}

func deliver(req SubmitRequest, result modbus.TransactionResult) {
	select {
	case req.ResultCh <- result:
	default:
	}
}
