package app_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/api"
	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/control"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/script"
)

type v03Exchange struct{ request, reply string }

func v03Slave(t *testing.T, respond func([]byte) []byte) (int, <-chan v03Exchange) {
	t.Helper()
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	wire := make(chan v03Exchange, 256)
	var server sync.WaitGroup
	server.Add(1)
	go func() {
		defer server.Done()
		for {
			conn, err := listener.AcceptTCP()
			if err != nil {
				return
			}
			func() {
				defer conn.Close()
				stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
				defer stop()
				for {
					var header [7]byte
					if _, err := io.ReadFull(conn, header[:]); err != nil {
						return
					}
					length := int(binary.BigEndian.Uint16(header[4:6]))
					if binary.BigEndian.Uint16(header[2:4]) != 0 || length < 6 || length > 254 || header[6] != 1 {
						t.Errorf("invalid simulated Modbus header: %x", header)
						return
					}
					request := make([]byte, 6+length)
					copy(request, header[:])
					if _, err := io.ReadFull(conn, request[len(header):]); err != nil {
						return
					}
					reply := respond(request)
					select {
					case wire <- v03Exchange{hex.EncodeToString(request), hex.EncodeToString(reply)}:
					case <-ctx.Done():
						return
					default:
						t.Errorf("simulated Modbus wire capture overflow")
						return
					}
					if reply != nil {
						if _, err := conn.Write(reply); err != nil {
							return
						}
					}
				}
			}()
		}
	}()
	t.Cleanup(func() {
		cancel()
		_ = listener.Close()
		server.Wait()
	})
	return listener.Addr().(*net.TCPAddr).Port, wire
}

func v03ReadReply(request []byte, values ...uint16) []byte {
	response := slices.Clone(request[:8])
	binary.BigEndian.PutUint16(response[4:], uint16(3+2*len(values)))
	response = append(response, byte(2*len(values)))
	for _, value := range values {
		response = binary.BigEndian.AppendUint16(response, value)
	}
	return response
}

func awaitV03Batch(t *testing.T, stream <-chan event.PointBatchEvent, match func(event.PointBatchEvent) bool) event.PointBatchEvent {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case batch, ok := <-stream:
			if !ok {
				t.Fatal("runtime update stream closed")
			}
			if match(batch) {
				return batch
			}
		case <-deadline:
			t.Fatal("expected runtime batch was not published")
		}
	}
}

func TestV03RuleConditionalAcquisitionPausesAndKeepsTenValues(t *testing.T) {
	var a atomic.Uint32
	var eventReads atomic.Int32
	port, _ := v03Slave(t, func(request []byte) []byte {
		switch addr := binary.BigEndian.Uint16(request[8:]); addr {
		case 0:
			return v03ReadReply(request, uint16(a.Load()))
		case 1:
			eventReads.Add(1)
			return v03ReadReply(request, 50)
		case 10:
			if quantity := binary.BigEndian.Uint16(request[10:]); quantity != 10 {
				t.Errorf("conditional poll quantity = %d, want 10", quantity)
			}
			return v03ReadReply(request, 101, 102, 103, 104, 105, 106, 107, 108, 109, 110)
		default:
			t.Errorf("unexpected acquisition address %d", addr)
			return nil
		}
	})
	bundle := runtimeBundle(port)
	template := &bundle.Templates[0]
	template.Tasks = append(template.Tasks, config.Task{
		ID: "task_cond", Enabled: true, Mode: "conditional", IntervalMS: 35, FunctionCode: 3, StartAddress: 10, Quantity: 10,
	})
	ids := []string{"pt_a1", "pt_a2", "pt_a3", "pt_a4", "pt_a5", "pt_a6", "pt_a7", "pt_a8", "pt_a9", "pt_a10"}
	for i, id := range ids {
		template.Points = append(template.Points, config.Point{ID: id, TaskID: "task_cond", Address: 10 + i, DataType: "uint16"})
	}
	template.Rules = []config.Rule{
		{ID: "rule_collect", Type: "conditional_task", TargetTaskID: "task_cond",
			When: config.Condition{Op: "eq", Point: "pt_low", Value: json.RawMessage("1")}},
		{ID: "rule_pulse", Type: "event_task", TargetTaskID: "task_high",
			When: config.Condition{Op: "rising_edge", Point: "pt_low"}},
	}
	rt := launchRuntime(t, t.Context(), bundle)
	updates := rt.Bus.SubscribeRules(t.Context())
	pollA := func(value uint32) {
		t.Helper()
		a.Store(value)
		if err := rt.Scheduler.TriggerTask(t.Context(), "dev_meter", "task_low"); err != nil {
			t.Fatal(err)
		}
		awaitV03Batch(t, updates, func(batch event.PointBatchEvent) bool {
			return batch.TaskID == "task_low" && len(batch.Values) == 1 && batch.Values[0].EngValue == uint16(value)
		})
	}
	pollA(0)
	for _, id := range ids {
		value, ok := rt.Store.Get("dev_meter", id)
		if !ok || value.LastGoodValue != nil {
			t.Fatalf("conditional task sampled at initial A=0: %+v", value)
		}
	}
	pollA(1)
	awaitV03Batch(t, updates, func(batch event.PointBatchEvent) bool {
		return batch.TaskID == "task_cond" && len(batch.Values) == 10 && batch.Values[0].Quality == point.QualityGood
	})
	pollA(1)
	pollA(1)
	pollA(0)
	paused := awaitV03Batch(t, updates, func(batch event.PointBatchEvent) bool {
		return batch.TaskID == "task_cond" && len(batch.Values) == 10 && batch.Values[0].Quality == point.QualityPaused
	})
	latestGoodAt := paused.Values[0].LastGoodAt
	// Observe several conditional-task intervals after disabling. A repeated
	// read or a second edge pulse would show up in the wire or the cache.
	timer := time.NewTimer(5 * 35 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	for i, id := range ids {
		value, ok := rt.Store.Get("dev_meter", id)
		want := uint16(101 + i)
		if !ok || value.Quality != point.QualityPaused || value.EngValue != want || value.LastGoodValue != want ||
			latestGoodAt.IsZero() || !value.LastGoodAt.Equal(latestGoodAt) {
			t.Errorf("paused %s = %+v, want last good %d at %v", id, value, want, latestGoodAt)
		}
	}
	if count := eventReads.Load(); count != 1 {
		t.Fatalf("one rising edge produced %d one-shot reads", count)
	}
}

func TestV03LuaFloodDoesNotBlockAcquisitionAndPhysicalWritesAreRejected(t *testing.T) {
	bundle := runtimeBundle(startRuntimeModbusSlave(t, func(_ uint16, _ int) (uint16, bool) { return 12, true }))
	bundle.Templates[0].VirtualPoints = []config.VirtualPoint{{ID: "vpt_result", DataType: "uint16", Source: "script"}}
	bundle.Templates[0].Scripts = []config.Script{{
		ID: "scr_point", Enabled: true, Trigger: &config.ScriptTrigger{Mode: "on_control"},
		Source: `
			local p = point.get("pt_low")
			assert(p.quality == "good" and p.value == 12)
			local ok, err = point.set("pt_low", 99)
			assert(not ok and err)
			assert(point.set("vpt_result", 99))
		`,
	}, {
		ID: "scr_flood", Enabled: true, Trigger: &config.ScriptTrigger{Mode: "on_control"},
		Source: "while true do end",
	}}
	rt := launchRuntime(t, t.Context(), bundle)
	updates := rt.Bus.SubscribeRules(t.Context())
	dropped := uint64(0)
	for i := 0; i < 64; i++ {
		if err := rt.Scripts.TriggerControl("dev_meter", "scr_flood"); err != nil {
			if err != script.ErrRateLimited && err != script.ErrQueueFull {
				t.Fatal(err)
			}
			dropped++
		}
	}
	if dropped == 0 || rt.Scripts.Metrics().DroppedTotal != dropped {
		t.Fatalf("script flood dropped %d, metrics %+v", dropped, rt.Scripts.Metrics())
	}
	if err := rt.Scheduler.TriggerTask(t.Context(), "dev_meter", "task_low"); err != nil {
		t.Fatal(err)
	}
	runtimeBatch(t, updates)
	if err := rt.Scripts.TriggerControl("dev_meter", "scr_point"); err != nil {
		t.Fatal(err)
	}
	batch := awaitV03Batch(t, updates, func(batch event.PointBatchEvent) bool {
		return len(batch.Values) == 1 && batch.Values[0].PointID == "vpt_result"
	})
	if v := batch.Values[0]; v.EngValue != uint16(99) || v.Quality != point.QualityGood {
		t.Fatalf("script virtual point: %+v", v)
	}
	if v, _ := rt.Store.Get("dev_meter", "pt_low"); v.EngValue != uint16(12) || v.Quality != point.QualityGood {
		t.Fatalf("script changed the physical point: %+v", v)
	}
}

func TestV03ControlTemplateInvokesBoundOnControlScript(t *testing.T) {
	port, _ := v03Slave(t, func(request []byte) []byte {
		return v03ReadReply(request, 1)
	})
	bundle := runtimeBundle(port)
	template := &bundle.Templates[0]
	template.VirtualPoints = append(template.VirtualPoints, config.VirtualPoint{ID: "vpt_ctrl", DataType: "uint16", Source: "script"})
	template.Scripts = []config.Script{{
		ID: "scr_ctrl", Enabled: true, Trigger: &config.ScriptTrigger{Mode: "on_control"},
		Source: `
			local params = ...
			assert(params.value == 5, "unexpected control parameters")
			local ok, err = point.set("vpt_ctrl", 1)
			assert(ok, err)
		`,
	}}
	template.ControlTemplates = []config.ControlTemplate{{
		ID: "ctrl_script", ScriptID: "scr_ctrl",
		Params: []config.ControlParam{{Name: "value", Type: "uint16", Required: true}},
	}}
	rt := launchRuntime(t, t.Context(), bundle)
	updates := rt.Bus.SubscribeRules(t.Context())
	server := httptest.NewServer(api.NewHandlerWithControls(bundle, rt.Store, rt.Scheduler, rt.Diagnostics, rt.Bus, "test", rt.Controls))
	t.Cleanup(server.Close)
	client := server.Client()
	client.Timeout = time.Second
	if err := rt.Scheduler.TriggerTask(t.Context(), "dev_meter", "task_low"); err != nil {
		t.Fatal(err)
	}
	runtimeBatch(t, updates)

	var accepted control.Execution
	callV03API(t, client, server.URL, http.MethodPost, "/api/v1/controls/execute",
		`{"device_id":"dev_meter","control_template_id":"ctrl_script","params":{"value":5}}`,
		http.StatusAccepted, &accepted)
	if accepted.ExecID == "" || accepted.Status != control.StatusAccepted {
		t.Fatalf("script control admission = %+v", accepted)
	}
	deadline := time.Now().Add(3 * time.Second)
	var result control.Execution
	for {
		callV03API(t, client, server.URL, http.MethodGet, "/api/v1/controls/"+accepted.ExecID, "", http.StatusOK, &result)
		if result.FinishedAt != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("script control did not finish: %+v", result)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if result.Status != control.StatusSucceeded || result.Result != "script_completed" || len(result.Steps) != 1 ||
		result.Steps[0].StepID != "scr_ctrl" || result.Steps[0].Type != "script" || result.Steps[0].Status != control.StatusSucceeded {
		t.Fatalf("script control result = %+v", result)
	}
	value, ok := rt.Store.Get("dev_meter", "vpt_ctrl")
	if !ok || value.EngValue != uint16(1) || value.Quality != point.QualityGood {
		t.Fatalf("on_control script did not write the virtual point: %+v", value)
	}
}

func TestV03RESTControlAgainstModbusTCPSlave(t *testing.T) {
	var register uint16
	var writes atomic.Int32
	port, wire := v03Slave(t, func(request []byte) []byte {
		function, address := request[7], binary.BigEndian.Uint16(request[8:])
		switch {
		case function == 3 && address == 0:
			return v03ReadReply(request, 1)
		case function == 3 && address == 20:
			return v03ReadReply(request, register)
		case function == 6 && address == 20:
			writes.Add(1)
			register = binary.BigEndian.Uint16(request[10:])
			if register == 9 {
				// Apply the write but withhold the acknowledgement.
				return nil
			}
			return slices.Clone(request)
		default:
			t.Errorf("unexpected control request: %x", request)
			return nil
		}
	})
	bundle := runtimeBundle(port)
	address := 20
	retries := 3
	bundle.Channels[0].Timing.ReadRetries = &retries
	bundle.Channels[0].Timing.ReadTimeoutMS = 120
	bundle.Channels[0].Timing.OfflineFailThreshold = 1
	bundle.Channels[0].Timing.OfflineProbeIntervalMS = 5000
	bundle.Templates[0].ControlTemplates = []config.ControlTemplate{{
		ID: "ctrl_set", Params: []config.ControlParam{{Name: "value", Type: "uint16", Required: true}},
		Preconditions: []config.Condition{{Op: "eq", Point: "pt_low", Value: json.RawMessage("1")}},
		Steps: []config.ControlStep{
			{ID: "set", Type: "modbus_write", FunctionCode: 6, Address: &address, ValueExpr: "params.value"},
			{ID: "wait", Type: "delay", DelayMS: 250},
			{ID: "confirm", Type: "read_back", FunctionCode: 3, Address: &address, ExpectedExpr: "params.value"},
			{ID: "check", Type: "check_point", Point: "pt_low"},
		},
		CleanupSteps: []config.ControlStep{{ID: "reset", Type: "modbus_write", FunctionCode: 6, Address: &address, ValueExpr: "0"}},
	}}
	rt := launchRuntime(t, t.Context(), bundle)
	updates := rt.Bus.SubscribeRules(t.Context())
	server := httptest.NewServer(api.NewHandlerWithControls(bundle, rt.Store, rt.Scheduler, rt.Diagnostics, rt.Bus, "test", rt.Controls))
	t.Cleanup(server.Close)
	client := server.Client()
	client.Timeout = time.Second
	if err := rt.Scheduler.TriggerTask(t.Context(), "dev_meter", "task_low"); err != nil {
		t.Fatal(err)
	}
	if batch := runtimeBatch(t, updates); len(batch.Values) != 1 || batch.Values[0].Quality != point.QualityGood {
		t.Fatalf("initial precondition poll = %+v", batch)
	}
	takeV03Exchange(t, wire)

	submit := func(value, key string, status int) control.Execution {
		t.Helper()
		var got control.Execution
		body := `{"device_id":"dev_meter","control_template_id":"ctrl_set","params":{"value":` + value + `},"idempotency_key":"` + key + `"}`
		if status != http.StatusAccepted {
			var problem struct{ Error struct{ Code string } }
			callV03API(t, client, server.URL, http.MethodPost, "/api/v1/controls/execute", body, status, &problem)
			want := map[int]string{400: "INVALID_ARGUMENT", 409: "CONTROL_BUSY", 503: "DEVICE_OFFLINE"}[status]
			if problem.Error.Code != want {
				t.Fatalf("HTTP %d error code = %q, want %q", status, problem.Error.Code, want)
			}
			return got
		}
		header := callV03API(t, client, server.URL, http.MethodPost, "/api/v1/controls/execute", body, status, &got)
		if got.ExecID == "" || header.Get("Location") != "/api/v1/controls/"+got.ExecID {
			t.Fatalf("missing control execution location: %+v %v", got, header)
		}
		return got
	}
	wait := func(id string) control.Execution {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for {
			var got control.Execution
			callV03API(t, client, server.URL, http.MethodGet, "/api/v1/controls/"+id, "", http.StatusOK, &got)
			if got.FinishedAt != nil {
				return got
			}
			if time.Now().After(deadline) {
				t.Fatalf("REST execution did not finish: %+v", got)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	submit(`"bad"`, "invalid", http.StatusBadRequest)
	first := submit("7", "first", http.StatusAccepted)
	if first.Status != control.StatusAccepted {
		t.Fatalf("first admission status = %s", first.Status)
	}
	outboundWrite := takeV03Exchange(t, wire)
	submit("8", "busy", http.StatusConflict)
	if duplicate := submit("7", "first", http.StatusAccepted); duplicate.ExecID != first.ExecID {
		t.Fatalf("in-flight idempotent submit returned another execution: %+v", duplicate)
	}
	result := wait(first.ExecID)
	outboundRead := takeV03Exchange(t, wire)
	if result.Status != control.StatusSucceeded || result.Result != "read_back_confirmed" || result.Source != "api" ||
		result.IdempotencyKey != "first" || len(result.Steps) != 4 {
		t.Fatalf("REST multistep execution = %+v", result)
	}
	wantIDs := []string{"set", "wait", "confirm", "check"}
	wantTypes := []string{"modbus_write", "delay", "read_back", "check_point"}
	wantFrames := []v03Exchange{outboundWrite, {}, outboundRead, {}}
	for i, step := range result.Steps {
		if step.StepID != wantIDs[i] || step.Type != wantTypes[i] || step.Status != control.StatusSucceeded ||
			step.StartedAt.IsZero() || step.FinishedAt.Before(step.StartedAt) ||
			(v03Exchange{step.RawTXHex, step.RawRXHex}) != wantFrames[i] {
			t.Errorf("REST step %d = %+v, want %q with wire frames %+v", i, step, wantIDs[i], wantFrames[i])
		}
	}
	submit("7", "first", http.StatusAccepted)
	unknown := submit("9", "silent", http.StatusAccepted)
	unanswered := takeV03Exchange(t, wire)
	result = wait(unknown.ExecID)
	if result.Status != control.StatusUnknownTimeout || len(result.Steps) != 1 ||
		result.Steps[0].Status != control.StatusUnknownTimeout || result.Steps[0].RawTXHex != unanswered.request ||
		result.Steps[0].RawRXHex != "" || unanswered.reply != "" {
		t.Fatalf("unanswered emitted write = %+v, wire %+v", result, unanswered)
	}
	if duplicate := submit("9", "silent", http.StatusAccepted); duplicate.ExecID != unknown.ExecID || duplicate.Status != control.StatusUnknownTimeout {
		t.Fatalf("unknown result did not remain idempotent: %+v", duplicate)
	}
	submit("8", "offline", http.StatusServiceUnavailable)
	var page struct {
		Items      []control.Execution
		NextCursor string `json:"next_cursor"`
		HasMore    bool   `json:"has_more"`
	}
	callV03API(t, client, server.URL, http.MethodGet, "/api/v1/controls?device_id=dev_meter&limit=1", "", http.StatusOK, &page)
	if len(page.Items) != 1 || page.Items[0].ExecID != unknown.ExecID || !page.HasMore || page.NextCursor == "" {
		t.Fatalf("first audit page = %+v", page)
	}
	callV03API(t, client, server.URL, http.MethodGet, "/api/v1/controls?device_id=dev_meter&status=succeeded&cursor="+page.NextCursor, "", http.StatusOK, &page)
	if len(page.Items) != 1 || page.Items[0].ExecID != first.ExecID || page.HasMore || page.NextCursor != "" {
		t.Fatalf("filtered second audit page = %+v", page)
	}
	select {
	case extra := <-wire:
		t.Fatalf("control was resent or cleanup wrote after ambiguous timeout: %+v", extra)
	default:
	}
	if count := writes.Load(); count != 2 {
		t.Fatalf("wire observed %d writes, want one acknowledged and one unacknowledged", count)
	}
}

func takeV03Exchange(t *testing.T, wire <-chan v03Exchange) v03Exchange {
	t.Helper()
	select {
	case frame := <-wire:
		return frame
	case <-time.After(3 * time.Second):
		t.Fatal("no request arrived at the simulated Modbus slave")
		return v03Exchange{}
	}
}

func callV03API(t *testing.T, client *http.Client, base, method, path, body string, status int, dest any) http.Header {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, base+path, bytes.NewBufferString(body))
	if err != nil {
		t.Fatal(err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	if res.StatusCode != status || res.Header.Get("Content-Type") != "application/json; charset=utf-8" {
		t.Fatalf("%s %s = HTTP %d %s, want HTTP %d JSON", method, path, res.StatusCode, data, status)
	}
	if err := json.Unmarshal(data, dest); err != nil {
		t.Fatalf("%s %s returned invalid JSON: %v: %s", method, path, err, data)
	}
	return res.Header
}

func TestRESTFeederQueryAgainstModbusTCPSlave(t *testing.T) {
	var selected uint16
	port, wire := v03Slave(t, func(request []byte) []byte {
		address := binary.BigEndian.Uint16(request[8:])
		switch {
		case request[7] == 3 && address == 0:
			return v03ReadReply(request, 1)
		case request[7] == 16 && address == 8120:
			if len(request) != 15 || request[12] != 2 || binary.BigEndian.Uint16(request[10:]) != 1 {
				t.Errorf("invalid fault selection: %x", request)
				return nil
			}
			selected = binary.BigEndian.Uint16(request[13:])
			reply := slices.Clone(request[:12])
			binary.BigEndian.PutUint16(reply[4:], 6)
			return reply
		case request[7] == 3 && address == 8121:
			if binary.BigEndian.Uint16(request[10:]) != 16 {
				t.Errorf("incorrect fault detail quantity: %x", request)
			}
			var values [16]uint16
			values[0] = 2 + selected
			values[7] = 123
			return v03ReadReply(request, values[:]...)
		default:
			t.Errorf("unexpected Modbus exchange: %x", request)
			return nil
		}
	})
	feeder, err := config.Load("../../examples/feeder-iiia-config.json")
	if err != nil {
		t.Fatal(err)
	}
	bundle := runtimeBundle(port)
	query := feeder.Templates[0].ControlTemplates[0]
	query.Params[0].Max = json.RawMessage("1") // Exercise a second index only on the simulator.
	bundle.Templates[0].ControlTemplates = []config.ControlTemplate{query}
	rt := launchRuntime(t, t.Context(), bundle)
	updates := rt.Bus.SubscribeRules(t.Context())
	if err := rt.Scheduler.TriggerTask(t.Context(), "dev_meter", "task_low"); err != nil {
		t.Fatal(err)
	}
	runtimeBatch(t, updates)
	takeV03Exchange(t, wire)
	server := httptest.NewServer(api.NewHandlerWithControls(bundle, rt.Store, rt.Scheduler, rt.Diagnostics, rt.Bus, "test", rt.Controls))
	defer server.Close()

	for _, index := range []string{"0", "1"} {
		var accepted, result control.Execution
		body := `{"device_id":"dev_meter","control_template_id":"query_fault","params":{"index":` + index + `}}`
		callV03API(t, server.Client(), server.URL, http.MethodPost, "/api/v1/controls/execute", body, 202, &accepted)
		want := expectV03QueryResult(t, server, accepted.ExecID, &result)
		wantCode := map[string]string{"0": "2", "1": "3"}[index]
		data, err := json.Marshal(want[0].Value)
		if err != nil || string(data) != wantCode || want[7].Unit != "kΩ" {
			t.Fatalf("result for index %s: %+v (%v)", index, want, err)
		}
	}
}

func expectV03QueryResult(t *testing.T, server *httptest.Server, id string, result *control.Execution) []control.ReadFieldResult {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		callV03API(t, server.Client(), server.URL, http.MethodGet, "/api/v1/controls/"+id, "", 200, result)
		if result.FinishedAt != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("query execution did not finish: %+v", result)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if result.Status != control.StatusSucceeded || result.Result != "read_completed" || len(result.Steps) != 2 ||
		len(result.Steps[1].ReadFields) != 14 {
		t.Fatalf("query result: %+v", result)
	}
	return result.Steps[1].ReadFields
}
