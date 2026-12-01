package app_test

import (
	"context"
	"encoding/binary"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/app"
	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/control"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

func waitControlFinished(t *testing.T, engine *control.Engine, id string) control.Execution {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		record, found, err := engine.Get(id)
		if err != nil || !found {
			t.Fatalf("control %s: %+v, %v", id, record, err)
		}
		if record.FinishedAt != nil {
			return record
		}
		if time.Now().After(deadline) {
			t.Fatalf("control did not finish: %+v", record)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitFault(t *testing.T, store *storage.Storage, match func(storage.FaultEvent) bool) storage.FaultEvent {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		page, err := store.QueryFaults(t.Context(), storage.FaultQuery{Limit: 100})
		if err != nil {
			t.Fatal(err)
		}
		for _, fault := range page.Items {
			if match(fault) {
				return fault
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected fault did not appear: %+v", page.Items)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestV04ControlAuditSurvivesRestartAndKeepsIdempotency(t *testing.T) {
	port, _ := v03Slave(t, func(request []byte) []byte {
		if request[7] == 3 {
			return v03ReadReply(request, 1)
		}
		return slices.Clone(request)
	})
	dir := t.TempDir()
	persistence, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	bundle := runtimeBundle(port)
	address := 20
	bundle.Templates[0].ControlTemplates = []config.ControlTemplate{{
		ID: "ctrl_set", Params: []config.ControlParam{{Name: "value", Type: "uint16", Required: true}},
		Steps: []config.ControlStep{{
			ID: "write", Type: "modbus_write", FunctionCode: 6, Address: &address, ValueExpr: "params.value",
		}},
	}}
	runtime, err := app.NewRuntime(t.Context(), bundle, nil, app.WithStorage(persistence))
	if err != nil {
		persistence.Close()
		t.Fatal(err)
	}
	updates := runtime.Bus.SubscribeRules(t.Context())
	if err := runtime.Scheduler.TriggerTask(t.Context(), "dev_meter", "task_low"); err != nil {
		runtime.Close()
		persistence.Close()
		t.Fatal(err)
	}
	if batch := runtimeBatch(t, updates); len(batch.Values) != 1 || batch.Values[0].Quality != point.QualityGood {
		runtime.Close()
		persistence.Close()
		t.Fatalf("initial poll = %+v", batch)
	}
	accepted, err := runtime.Controls.Execute(t.Context(), control.ExecuteRequest{
		IdempotencyKey: "restart-key", Source: "test", DeviceID: "dev_meter",
		ControlTemplateID: "ctrl_set", Params: map[string]any{"value": 7},
	})
	if err != nil {
		t.Fatal(err)
	}
	result := waitControlFinished(t, runtime.Controls, accepted.ExecID)
	if result.Status != control.StatusSucceeded || result.Result != "write_acked" || len(result.Steps) != 1 {
		t.Fatalf("control result = %+v", result)
	}
	runtime.Close()
	if err := persistence.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	audit := storage.NewAuditStore(reopened)
	got, found, err := audit.Get(accepted.ExecID)
	if err != nil || !found || got.Status != control.StatusSucceeded || got.Result != "write_acked" ||
		got.IdempotencyKey != "restart-key" || len(got.Steps) != 1 || got.Steps[0].RawTXHex == "" {
		t.Fatalf("audit after restart = %+v, %t, %v", got, found, err)
	}
	duplicate, created, err := audit.Create(got)
	if err != nil || created || duplicate.ExecID != accepted.ExecID {
		t.Fatalf("idempotency after restart = %+v, %t, %v", duplicate, created, err)
	}
}

func TestV04HistoryIsFlushedOnShutdown(t *testing.T) {
	port, _ := v03Slave(t, func(request []byte) []byte {
		return v03ReadReply(request, 42)
	})
	dir := t.TempDir()
	persistence, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	bundle := runtimeBundle(port)
	bundle.Templates[0].Points[0].History = &config.History{Policy: "all"}
	bundle.Templates[0].VirtualPoints = []config.VirtualPoint{{
		ID: "vpt_event", DataType: "uint16", Source: "script",
		History: &config.History{Policy: "on_event"},
	}}
	runtime, err := app.NewRuntime(t.Context(), bundle, nil, app.WithStorage(persistence))
	if err != nil {
		persistence.Close()
		t.Fatal(err)
	}
	updates := runtime.Bus.SubscribeRules(t.Context())
	if err := runtime.Scheduler.TriggerTask(t.Context(), "dev_meter", "task_low"); err != nil {
		runtime.Close()
		persistence.Close()
		t.Fatal(err)
	}
	if batch := runtimeBatch(t, updates); len(batch.Values) != 1 || batch.Values[0].Quality != point.QualityGood {
		runtime.Close()
		persistence.Close()
		t.Fatalf("initial poll = %+v", batch)
	}
	if err := runtime.SetVirtualPoint("dev_meter", "vpt_event", uint16(9)); err != nil {
		runtime.Close()
		persistence.Close()
		t.Fatal(err)
	}
	runtime.Close()
	if err := persistence.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	page, err := reopened.QueryHistory(context.Background(), storage.HistoryQuery{
		DeviceID: "dev_meter", PointID: "pt_low", Limit: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].ValueText != "42" || page.Items[0].Quality != "good" {
		t.Fatalf("persisted history = %+v", page.Items)
	}
	explicit, err := reopened.QueryHistory(context.Background(), storage.HistoryQuery{
		DeviceID: "dev_meter", PointID: "vpt_event", Limit: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(explicit.Items) != 1 || explicit.Items[0].ValueText != "9" {
		t.Fatalf("on_event history = %+v", explicit.Items)
	}
}

func TestV04DeviceOfflineAndRecoveryFaults(t *testing.T) {
	listener, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var respond atomic.Bool
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		var request [256]byte
		for {
			n, peer, err := listener.ReadFrom(request[:])
			if err != nil {
				return
			}
			if n != 8 || !respond.Load() {
				continue
			}
			frame := []byte{request[0], 3, 2, 0, 42}
			frame = binary.LittleEndian.AppendUint16(frame, modbus.CRC16(frame))
			if _, err := listener.WriteTo(frame, peer); err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-serveDone
	})

	dir := t.TempDir()
	persistence, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	bundle := runtimeBundle(listener.LocalAddr().(*net.UDPAddr).Port)
	bundle.Channels[0].Mode = "rtu_over_udp"
	bundle.Channels[0].Timing.OfflineFailThreshold = 1
	bundle.Channels[0].Timing.OfflineProbeIntervalMS = 50
	bundle.Channels[0].Timing.ReadTimeoutMS = 100
	runtime, err := app.NewRuntime(t.Context(), bundle, nil, app.WithStorage(persistence))
	if err != nil {
		persistence.Close()
		t.Fatal(err)
	}
	defer func() {
		runtime.Close()
		_ = persistence.Close()
	}()
	updates := runtime.Bus.SubscribeRules(t.Context())

	respond.Store(false)
	if err := runtime.Scheduler.TriggerTask(t.Context(), "dev_meter", "task_low"); err != nil {
		t.Fatal(err)
	}
	failure := runtimeBatch(t, updates)
	if failure.DeviceID != "dev_meter" || len(failure.Values) == 0 {
		t.Fatalf("offline acquisition = %+v", failure)
	}
	for _, value := range failure.Values {
		if value.Quality != point.QualityBadComm {
			t.Fatalf("offline acquisition = %+v", failure)
		}
	}
	offline := waitFault(t, persistence, func(fault storage.FaultEvent) bool {
		return fault.EntityType == "device" && fault.EntityID == "dev_meter" &&
			fault.EventType == "offline" && fault.ResolvedAt == nil
	})
	if offline.Severity != "warn" {
		t.Fatalf("offline fault = %+v", offline)
	}

	respond.Store(true)
	deadline := time.Now().Add(3 * time.Second)
	for {
		health, _ := runtime.Scheduler.DeviceHealth("dev_meter")
		if health.State == "online" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("device did not recover: %+v", health)
		}
		time.Sleep(10 * time.Millisecond)
	}
	recovered := waitFault(t, persistence, func(fault storage.FaultEvent) bool {
		return fault.EntityType == "device" && fault.EntityID == "dev_meter" && fault.EventType == "recovered"
	})
	if recovered.Severity != "info" || recovered.ResolvedAt == nil {
		t.Fatalf("recovery fault = %+v", recovered)
	}
	page, err := persistence.QueryFaults(t.Context(), storage.FaultQuery{
		EntityType: "device", EntityID: "dev_meter", UnresolvedOnly: true,
	})
	if err != nil || len(page.Items) != 0 {
		t.Fatalf("unresolved device faults after recovery = %+v, %v", page.Items, err)
	}
}
