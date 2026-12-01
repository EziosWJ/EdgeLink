package control

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/scheduler"
)

type testPointReader []point.PointValue

func (p testPointReader) Snapshot() []point.PointValue { return p }

type controlScheduler struct {
	disconnected bool
	state        scheduler.HealthState
	jobs         chan scheduler.SubmitRequest
}

func (s *controlScheduler) ChannelStats(string) (scheduler.ChannelMetrics, bool) {
	return scheduler.ChannelMetrics{Connected: !s.disconnected}, true
}

func (s *controlScheduler) DeviceHealth(string) (scheduler.DeviceHealth, bool) {
	return scheduler.DeviceHealth{State: s.state}, true
}

func (s *controlScheduler) Submit(ctx context.Context, job scheduler.SubmitRequest) error {
	result := make(chan modbus.TransactionResult, 1)
	resultToEngine := job.ResultCh
	job.ResultCh = result
	select {
	case s.jobs <- job:
		go func() {
			select {
			case reply := <-result:
				resultToEngine <- reply
			case <-ctx.Done():
				resultToEngine <- modbus.TransactionResult{Err: ctx.Err()}
			}
		}()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type tracedAudit struct {
	*MemoryAuditStore
	failCreate bool
	mu         sync.Mutex
	statuses   []Status
}

func (a *tracedAudit) Create(record Execution) (Execution, bool, error) {
	if a.failCreate {
		return Execution{}, false, errors.New("write audit: storage full")
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	a.statuses = append(a.statuses, record.Status)
	return a.MemoryAuditStore.Create(record)
}

func (a *tracedAudit) Update(record Execution) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.statuses = append(a.statuses, record.Status)
	return a.MemoryAuditStore.Update(record)
}

func (a *tracedAudit) history() []Status {
	a.mu.Lock()
	defer a.mu.Unlock()
	return slices.Clone(a.statuses)
}

func testControl(t *testing.T, quality point.Quality, sched *controlScheduler, audit AuditStore) *Engine {
	t.Helper()
	address := 10
	bundle := &config.Bundle{
		Channels: []config.Channel{{ID: "tcp", Enabled: true}},
		Devices: []config.DeviceInstance{
			{ID: "meter", Enabled: true, ChannelID: "tcp", SlaveID: 1, TemplateID: "fixture", TemplateVersion: "1"},
			{ID: "other", Enabled: true, ChannelID: "tcp", SlaveID: 2, TemplateID: "fixture", TemplateVersion: "1"},
		},
		Templates: []config.DeviceTemplate{{ID: "fixture", Version: "1", ControlTemplates: []config.ControlTemplate{{
			ID:            "set",
			Params:        []config.ControlParam{{Name: "value", Type: "uint16", Required: true, Min: json.RawMessage("1"), Max: json.RawMessage("10")}},
			Preconditions: []config.Condition{{Op: "eq", Point: "ready", Value: json.RawMessage("true"), AllowNonGood: true}},
			Steps: []config.ControlStep{
				{ID: "write", Type: "modbus_write", FunctionCode: 6, Address: &address, ValueExpr: "params.value"},
				{ID: "read", Type: "read_back", FunctionCode: 3, Address: &address, ExpectedExpr: "params.value", ConfirmRetries: 1},
				{ID: "check", Type: "check_point", Point: "ready"},
			},
			CleanupSteps: []config.ControlStep{{ID: "reset", Type: "modbus_write", FunctionCode: 6, Address: &address, ValueExpr: "0"}},
		}}}},
	}
	reader := testPointReader{
		{DeviceID: "meter", PointID: "ready", Quality: quality, EngValue: true},
		{DeviceID: "other", PointID: "ready", Quality: point.QualityGood, EngValue: true},
	}
	engine, err := NewEngine(t.Context(), bundle, sched, reader, audit)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(engine.Close)
	return engine
}

func controlRequest(device, key string) ExecuteRequest {
	return ExecuteRequest{DeviceID: device, ControlTemplateID: "set", IdempotencyKey: key,
		Source: "api", Params: map[string]any{"value": 7}}
}

func receiveControlJob(t *testing.T, jobs <-chan scheduler.SubmitRequest, slave uint8, function modbus.FunctionCode) scheduler.SubmitRequest {
	t.Helper()
	select {
	case job := <-jobs:
		if job.ChannelID != "tcp" || job.Kind != scheduler.JobControl || job.Priority != scheduler.PriorityControl ||
			!job.NoRetry || job.Request.SlaveID != slave || job.Request.Function != function {
			t.Errorf("wrong control scheduler job: %+v", job)
		}
		return job
	case <-time.After(3 * time.Second):
		t.Fatal("missing control scheduler job")
		return scheduler.SubmitRequest{}
	}
}

func expectControlFinished(t *testing.T, eng *Engine, id string) Execution {
	t.Helper()
	deadline := time.After(3 * time.Second)
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for {
		record, ok, err := eng.Get(id)
		if err != nil || !ok {
			t.Fatalf("execution %s: %+v, %v", id, record, err)
		}
		if record.FinishedAt != nil {
			return record
		}
		select {
		case <-ticker.C:
		case <-deadline:
			t.Fatalf("execution did not finish: %+v", record)
		}
	}
}

func TestManualWriteSharesControlAdmissionAndAudit(t *testing.T) {
	sched := &controlScheduler{jobs: make(chan scheduler.SubmitRequest)}
	audit := &tracedAudit{MemoryAuditStore: NewMemoryAuditStore()}
	engine := testControl(t, point.QualityGood, sched, audit)
	request := modbus.Request{SlaveID: 1, Function: modbus.FCWriteSingleRegister, Quantity: 1, Data: []byte{0, 7}}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := engine.ManualWrite(ctx, "tcp", "", request)
		done <- err
	}()
	var job scheduler.SubmitRequest
	select {
	case job = <-sched.jobs:
	case <-ctx.Done():
		t.Fatal("manual write did not reach scheduler")
	}
	if job.Kind != scheduler.JobManual || job.Priority != scheduler.PriorityManual || !job.NoRetry {
		t.Fatalf("unexpected manual write job: %+v", job)
	}
	if got := audit.history(); !slices.Equal(got, []Status{StatusAccepted}) {
		t.Fatalf("audit before dispatch = %v", got)
	}
	if _, err := engine.Execute(ctx, controlRequest("meter", "during-manual")); !errors.Is(err, ErrControlBusy) {
		t.Fatalf("control during manual write returned %v", err)
	}
	job.ResultCh <- modbus.TransactionResult{}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := audit.history(); !slices.Equal(got, []Status{StatusAccepted, StatusSucceeded}) {
		t.Fatalf("audit after dispatch = %v", got)
	}
}

func TestControlAdmissionGates(t *testing.T) {
	for _, tc := range []struct {
		name         string
		quality      point.Quality
		offline      bool
		disconnected bool
		failCreate   bool
		badParams    bool
		want         error
	}{
		{name: "invalid bound", badParams: true, want: ErrInvalidControl},
		{name: "offline device", offline: true, want: ErrDeviceUnavailable},
		{name: "disconnected channel", disconnected: true, want: ErrDeviceUnavailable},
		{name: "bad communication", quality: point.QualityBadComm, want: ErrPrecondition},
		{name: "invalid", quality: point.QualityInvalid, want: ErrPrecondition},
		{name: "stale", quality: point.QualityStale, want: ErrPrecondition},
		{name: "paused", quality: point.QualityPaused, want: ErrPrecondition},
		{name: "init", quality: point.QualityInit, want: ErrPrecondition},
		{name: "audit failure", failCreate: true, want: ErrStorageUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			audit := &tracedAudit{MemoryAuditStore: NewMemoryAuditStore(), failCreate: tc.failCreate}
			sched := &controlScheduler{jobs: make(chan scheduler.SubmitRequest, 1), disconnected: tc.disconnected}
			if tc.offline {
				sched.state = scheduler.Offline
			}
			quality := tc.quality
			if quality == "" {
				quality = point.QualityGood
			}
			eng := testControl(t, quality, sched, audit)
			request := controlRequest("meter", "key")
			if tc.badParams {
				request.Params["value"] = 11
			}
			record, err := eng.Execute(t.Context(), request)
			if !errors.Is(err, tc.want) || record.Status != StatusRejected || record.FinishedAt == nil {
				t.Fatalf("execute = %+v, %v, want %v", record, err, tc.want)
			}
			if len(audit.history()) != 0 {
				t.Fatalf("rejected control was marked accepted: %v", audit.history())
			}
			select {
			case job := <-sched.jobs:
				job.ResultCh <- modbus.TransactionResult{}
				t.Fatalf("rejected control dispatched: %+v", job)
			default:
			}
		})
	}
}

func TestControlBusyIdempotencyAndReadbackCleanup(t *testing.T) {
	audit := &tracedAudit{MemoryAuditStore: NewMemoryAuditStore()}
	sched := &controlScheduler{jobs: make(chan scheduler.SubmitRequest)}
	eng := testControl(t, point.QualityGood, sched, audit)
	request := controlRequest("meter", "key")
	accepted, err := eng.Execute(t.Context(), request)
	if err != nil || accepted.ExecID == "" || accepted.Status != StatusAccepted || string(accepted.ParamsJSON) != "{\"value\":7}" {
		t.Fatalf("accept = %+v, %v", accepted, err)
	}
	write := receiveControlJob(t, sched.jobs, 1, 6)
	if got := audit.history(); !slices.Equal(got, []Status{StatusAccepted, StatusRunning}) {
		write.ResultCh <- modbus.TransactionResult{}
		t.Fatalf("audit before first transport submit = %v", got)
	}
	if duplicate, err := eng.Execute(t.Context(), request); err != nil || duplicate.ExecID != accepted.ExecID || duplicate.Status != StatusRunning {
		t.Errorf("in-flight duplicate = %+v, %v", duplicate, err)
	}
	if busy, err := eng.Execute(t.Context(), controlRequest("meter", "different")); !errors.Is(err, ErrControlBusy) || busy.Status != StatusRejected {
		t.Errorf("different request during control = %+v, %v", busy, err)
	}
	other, err := eng.Execute(t.Context(), controlRequest("other", "independent"))
	if err != nil {
		t.Fatalf("separate device on the same channel was blocked: %v", err)
	}
	otherWrite := receiveControlJob(t, sched.jobs, 2, 6)
	otherWrite.ResultCh <- modbus.TransactionResult{}
	otherRead := receiveControlJob(t, sched.jobs, 2, 3)
	otherRead.ResultCh <- modbus.TransactionResult{Response: modbus.Response{Data: []byte{0, 7}}}
	if result := expectControlFinished(t, eng, other.ExecID); result.Status != StatusSucceeded || len(result.Steps) != 3 {
		t.Fatalf("separate device should complete while the first waits: %+v", result)
	}
	write.ResultCh <- modbus.TransactionResult{RawTX: []byte{6, 7}, RawRX: []byte{6, 7}}
	for i := 0; i < 2; i++ {
		read := receiveControlJob(t, sched.jobs, 1, 3)
		read.ResultCh <- modbus.TransactionResult{Response: modbus.Response{Data: []byte{0, 6}}, RawTX: []byte{3}, RawRX: []byte{3, 6}}
	}
	reset := receiveControlJob(t, sched.jobs, 1, 6)
	if !slices.Equal(reset.Request.Data, []byte{0, 0}) {
		t.Errorf("cleanup request = %+v", reset.Request)
	}
	reset.ResultCh <- modbus.TransactionResult{Response: modbus.Response{ExceptionCode: 2}, RawTX: []byte{6, 0}, RawRX: []byte{0x86, 2}}
	record := expectControlFinished(t, eng, accepted.ExecID)
	if record.Status != StatusFailed || record.CleanupError == "" || len(record.Steps) != 4 {
		t.Fatalf("failed readback audit = %+v", record)
	}
	for i, step := range record.Steps {
		wantID := []string{"write", "read", "read", "reset"}[i]
		wantStatus := []Status{StatusSucceeded, StatusFailed, StatusFailed, StatusFailed}[i]
		wantAttempt := []int{0, 1, 2, 0}[i]
		if step.StepID != wantID || step.Status != wantStatus || step.Attempt != wantAttempt || step.Cleanup != (i == 3) ||
			step.RawTXHex == "" || step.RawRXHex == "" || step.FinishedAt.Before(step.StartedAt) {
			t.Errorf("step %d audit = %+v", i, step)
		}
	}
	if again, err := eng.Execute(t.Context(), request); err != nil || again.ExecID != accepted.ExecID || again.Status != StatusFailed {
		t.Fatalf("finished duplicate = %+v, %v", again, err)
	}
	if all, err := eng.List(); err != nil || len(all) != 2 {
		t.Fatalf("duplicate created another audit: %+v, %v", all, err)
	}
}

func TestControlTimeoutBeforeSendIsFailed(t *testing.T) {
	audit := NewMemoryAuditStore()
	sched := &controlScheduler{jobs: make(chan scheduler.SubmitRequest)}
	eng := testControl(t, point.QualityGood, sched, audit)
	accepted, err := eng.Execute(t.Context(), controlRequest("meter", "key"))
	if err != nil {
		t.Fatal(err)
	}
	send := receiveControlJob(t, sched.jobs, 1, 6)
	send.ResultCh <- modbus.TransactionResult{Err: context.DeadlineExceeded, RawTX: []byte{0x06}}
	cleanup := receiveControlJob(t, sched.jobs, 1, 6)
	cleanup.ResultCh <- modbus.TransactionResult{}
	record := expectControlFinished(t, eng, accepted.ExecID)
	if record.Status != StatusFailed || len(record.Steps) != 2 || record.Steps[0].RawTXHex != "" ||
		record.Steps[0].Status != StatusFailed || !record.Steps[1].Cleanup {
		t.Fatalf("write timeout without transport send evidence = %+v", record)
	}
}

func TestModbusQueryKeepsResultsBoundToExecution(t *testing.T) {
	sched := &controlScheduler{jobs: make(chan scheduler.SubmitRequest)}
	engine := testQueryEngine(t, sched)
	for _, index := range []int{0, 1} {
		execution := submitTestQuery(t, engine, index)
		write := receiveControlJob(t, sched.jobs, 1, 16)
		if write.Request.Address != 8120 || write.Request.Quantity != 1 ||
			!slices.Equal(write.Request.Data, []byte{0, byte(index)}) {
			t.Fatalf("select index %d: %+v", index, write.Request)
		}
		write.ResultCh <- modbus.TransactionResult{}
		read := receiveControlJob(t, sched.jobs, 1, 3)
		if read.Request.Address != 8121 || read.Request.Quantity != 2 {
			t.Fatalf("read detail: %+v", read.Request)
		}
		_, err := engine.Execute(t.Context(), ExecuteRequest{
			DeviceID: "meter", ControlTemplateID: "query", Params: map[string]any{"index": 0},
		})
		if !errors.Is(err, ErrControlBusy) {
			t.Fatalf("second query during read: %v", err)
		}
		if index == 0 {
			read.ResultCh <- modbus.TransactionResult{Err: context.DeadlineExceeded}
			read = receiveControlJob(t, sched.jobs, 1, 3)
		}
		read.ResultCh <- modbus.TransactionResult{Response: modbus.Response{
			Function: 3, Data: []byte{0, byte(index + 2), 0, 30},
		}}
		result := expectControlFinished(t, engine, execution.ExecID)
		last := result.Steps[len(result.Steps)-1]
		if result.Status != StatusSucceeded || result.Result != "read_completed" ||
			last.Attempt != 2-index || len(last.ReadFields) != 2 ||
			last.ReadFields[0].Value != uint16(index+2) || last.ReadFields[1].Value != float64(3) {
			t.Fatalf("query result for index %d: %+v", index, result)
		}
		if index == 0 && last.ReadFields[0].Label != "Undervoltage" {
			t.Fatalf("decoded enum: %+v", last.ReadFields[0])
		}
	}
	results, err := engine.List()
	if err != nil || len(results) != 2 || results[0].ExecID == results[1].ExecID ||
		results[1].Steps[2].ReadFields[0].Value != uint16(2) ||
		string(results[1].ParamsJSON) != "{\"index\":0}" {
		t.Fatalf("per-execution history: %+v, %v", results, err)
	}
}

func TestModbusQueryStopsAtFailedWriteOrInvalidRead(t *testing.T) {
	sched := &controlScheduler{jobs: make(chan scheduler.SubmitRequest)}
	engine := testQueryEngine(t, sched)

	execution := submitTestQuery(t, engine, 0)
	write := receiveControlJob(t, sched.jobs, 1, 16)
	write.ResultCh <- modbus.TransactionResult{MayHaveSent: true, Err: context.DeadlineExceeded}
	if result := expectControlFinished(t, engine, execution.ExecID); result.Status != StatusUnknownTimeout || len(result.Steps) != 1 {
		t.Fatalf("unconfirmed write must stop the query: %+v", result)
	}

	execution = submitTestQuery(t, engine, 0)
	write = receiveControlJob(t, sched.jobs, 1, 16)
	write.ResultCh <- modbus.TransactionResult{}
	read := receiveControlJob(t, sched.jobs, 1, 3)
	read.ResultCh <- modbus.TransactionResult{Response: modbus.Response{Function: 3, ExceptionCode: 2}}
	if result := expectControlFinished(t, engine, execution.ExecID); result.Status != StatusFailed || len(result.Steps) != 2 {
		t.Fatalf("Modbus exceptions must fail without retries: %+v", result)
	}

	execution = submitTestQuery(t, engine, 0)
	write = receiveControlJob(t, sched.jobs, 1, 16)
	write.ResultCh <- modbus.TransactionResult{}
	read = receiveControlJob(t, sched.jobs, 1, 3)
	read.ResultCh <- modbus.TransactionResult{Response: modbus.Response{Function: 3, Data: []byte{0, 1, 0xff, 0xff}}}
	result := expectControlFinished(t, engine, execution.ExecID)
	if result.Status != StatusFailed || len(result.Steps) != 2 {
		t.Fatalf("failed field must fail query: %+v", result)
	}
	fields := result.Steps[1].ReadFields
	if len(fields) != 2 || fields[0].Value != uint16(1) || fields[1].Error == "" {
		t.Fatalf("partial data must remain in the audit: %+v", fields)
	}
}

func testQueryEngine(t *testing.T, sched *controlScheduler) *Engine {
	t.Helper()
	selectAddress, readAddress, scale := 8120, 8121, 0.1
	template := config.DeviceTemplate{ID: "fixture", Version: "1", ControlTemplates: []config.ControlTemplate{{
		ID: "query", ShowAsQuery: true,
		Params: []config.ControlParam{{Name: "index", Type: "uint16", Required: true}},
		Steps: []config.ControlStep{
			{ID: "index", Type: "modbus_write", FunctionCode: 16, Address: &selectAddress, ValueExpr: "params.index"},
			{ID: "detail", Type: "modbus_read", FunctionCode: 3, Address: &readAddress, Quantity: 2, ReadRetries: 1, ReadWindowMS: 1000,
				ReadFields: []config.Point{
					{ID: "code", Address: 8121, DataType: "uint16", EnumMap: map[string]string{"2": "Undervoltage"}},
					{ID: "voltage", Address: 8122, DataType: "uint16", Scale: &scale, MaxValid: json.RawMessage("500")},
				}},
		},
	}}}
	bundle := &config.Bundle{
		Channels: []config.Channel{{ID: "tcp", Enabled: true}},
		Devices: []config.DeviceInstance{
			{ID: "meter", Enabled: true, ChannelID: "tcp", SlaveID: 1, TemplateID: "fixture", TemplateVersion: "1"},
		},
		Templates: []config.DeviceTemplate{template},
	}
	engine, err := NewEngine(t.Context(), bundle, sched, testPointReader{}, NewMemoryAuditStore())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(engine.Close)
	return engine
}

func submitTestQuery(t *testing.T, engine *Engine, index int) Execution {
	t.Helper()
	execution, err := engine.Execute(t.Context(), ExecuteRequest{
		DeviceID: "meter", ControlTemplateID: "query", Params: map[string]any{"index": index},
	})
	if err != nil {
		t.Fatal(err)
	}
	return execution
}
