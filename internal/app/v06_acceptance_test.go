package app_test

import (
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/api"
	"github.com/EziosWJ/EdgeLink/internal/app"
	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

func v06Bundle(portA, portB int) *config.Bundle {
	zero := 0
	timing := config.Timing{ReadRetries: &zero, InterTxGapMS: &zero, ReconnectBackoffMinMS: 5000}
	return &config.Bundle{
		SchemaVersion: 1,
		System:        config.System{HistoryMaxMB: 16, ForwardQueueMaxMB: 8},
		Channels: []config.Channel{
			{ID: "ch_a", Enabled: true, Mode: "tcp",
				Network: &config.Network{Host: "127.0.0.1", Port: portA}, Timing: timing},
			{ID: "ch_b", Enabled: true, Mode: "tcp",
				Network: &config.Network{Host: "127.0.0.1", Port: portB}, Timing: timing},
		},
		Templates: []config.DeviceTemplate{{
			ID: "tpl_meter", Version: "1.0.0",
			Tasks: []config.Task{{
				ID: "task_read", Enabled: true, Mode: "periodic", IntervalMS: 20,
				FunctionCode: 3, Quantity: 1,
			}},
			Points: []config.Point{{ID: "pt_value", TaskID: "task_read", DataType: "uint16"}},
		}},
		Devices: []config.DeviceInstance{
			{ID: "dev_a", Enabled: true, ChannelID: "ch_a", SlaveID: 1, TemplateID: "tpl_meter", TemplateVersion: "1.0.0"},
			{ID: "dev_b", Enabled: true, ChannelID: "ch_b", SlaveID: 1, TemplateID: "tpl_meter", TemplateVersion: "1.0.0"},
		},
	}
}

func v06AwaitGood(t *testing.T, rt *app.Runtime, device string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		value, ok := rt.Store.Get(device, "pt_value")
		if ok && value.Quality == point.QualityGood {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s did not reach good quality: %+v", device, value)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestV06PartialPublishKeepsUnaffectedChannelCollecting(t *testing.T) {
	portA, _ := v03Slave(t, func(request []byte) []byte { return v03ReadReply(request, 11) })
	portB, _ := v03Slave(t, func(request []byte) []byte { return v03ReadReply(request, 22) })
	dir := t.TempDir()
	persistence, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer persistence.Close()
	old := v06Bundle(portA, portB)
	old.Revision = 1
	payload, err := json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	revision, created, err := persistence.EnsureFirstRevision(t.Context(), 1, payload, "test", time.Now())
	if err != nil || !created || revision != 1 {
		t.Fatalf("seed revision = %d, %t, %v", revision, created, err)
	}
	rt, err := app.NewRuntime(t.Context(), old, nil, app.WithStorage(persistence))
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	v06AwaitGood(t, rt, "dev_a")
	v06AwaitGood(t, rt, "dev_b")
	before, _ := rt.Scheduler.ChannelStats("ch_a")

	candidates := rt.Bus.SubscribeSnapshots(t.Context())
	service := app.NewConfigService(rt, persistence, app.NewPublisher(rt, persistence, nil))

	changed := v06Bundle(portA, portB)
	changed.Devices[1].Overrides = &config.Overrides{TaskIntervalsMS: map[string]int{"task_read": 40}}
	changedPayload, err := json.Marshal(changed)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.SaveDraft(t.Context(), 1, changedPayload); err != nil {
		t.Fatal(err)
	}
	view, err := service.ValidateDraft(t.Context())
	if err != nil || !view.Valid || len(view.Errors) != 0 {
		t.Fatalf("draft validation = %+v, %v", view, err)
	}
	plan, err := service.DiffDraft(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(plan.AffectedChannels) != 1 || plan.AffectedChannels[0] != "ch_b" ||
		len(plan.Devices.Updated) != 1 || plan.Devices.Updated[0] != "dev_b" {
		t.Fatalf("diff plan = %+v", plan)
	}
	published, err := service.Publish(t.Context(), "device B interval")
	if err != nil {
		t.Fatal(err)
	}
	if published.Revision != 2 || published.Status != storage.RevisionStatusActive {
		t.Fatalf("publish view = %+v", published)
	}
	if len(published.Summary.RestartedChannels) != 1 || published.Summary.RestartedChannels[0] != "ch_b" {
		t.Fatalf("restarted channels = %+v", published.Summary)
	}
	if rt.CurrentBundle().Revision != 2 || rt.CurrentBundle().Devices[1].Overrides == nil {
		t.Fatalf("runtime bundle not applied: %+v", rt.CurrentBundle())
	}
	if active, found, err := persistence.ActiveRevision(t.Context()); err != nil || !found || active.Revision != 2 {
		t.Fatalf("active revision = %+v, %t, %v", active, found, err)
	}

	// Channel A must have kept acquiring without a communication-loss batch.
	deadline := time.Now().Add(250 * time.Millisecond)
	goodA := 0
	for time.Now().Before(deadline) {
		select {
		case batch := <-candidates:
			for _, value := range batch.Values {
				if value.DeviceID != "dev_a" {
					continue
				}
				if value.Quality != point.QualityGood {
					t.Fatalf("channel A degraded during publish: %+v", value)
				}
				goodA++
			}
		case <-time.After(5 * time.Millisecond):
		}
	}
	if goodA == 0 {
		t.Fatal("channel A published no samples after the partial publish")
	}
	after, _ := rt.Scheduler.ChannelStats("ch_a")
	if !after.Connected || after.Transactions <= before.Transactions {
		t.Fatalf("channel A stopped collecting: before=%+v after=%+v", before, after)
	}
	v06AwaitGood(t, rt, "dev_b")

	// An invalid draft must be rejected without disturbing either channel.
	broken := v06Bundle(portA, portB)
	broken.Devices[0].ChannelID = "ch_missing"
	brokenPayload, err := json.Marshal(broken)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.SaveDraft(t.Context(), 2, brokenPayload); err != nil {
		t.Fatal(err)
	}
	if invalid, err := service.ValidateDraft(t.Context()); err != nil || invalid.Valid {
		t.Fatalf("invalid draft validation = %+v, %v", invalid, err)
	}
	if _, err := service.Publish(t.Context(), "broken"); err == nil {
		t.Fatal("invalid draft was published")
	}
	if rt.CurrentBundle().Revision != 2 {
		t.Fatalf("runtime bundle changed after rejected publish: %+v", rt.CurrentBundle())
	}
	v06AwaitGood(t, rt, "dev_a")
	v06AwaitGood(t, rt, "dev_b")

	// Rolling back creates a new active revision and restores the old config.
	rolled, err := service.Rollback(t.Context(), 1)
	if err != nil {
		t.Fatal(err)
	}
	if rolled.Revision != 3 || rt.CurrentBundle().Revision != 3 ||
		rt.CurrentBundle().Devices[1].Overrides != nil {
		t.Fatalf("rollback view=%+v bundle=%+v", rolled, rt.CurrentBundle())
	}
	active, found, err := persistence.ActiveRevision(t.Context())
	if err != nil || !found || active.Revision != 3 || active.Status != storage.RevisionStatusActive {
		t.Fatalf("active revision after rollback = %+v, %t, %v", active, found, err)
	}
	v06AwaitGood(t, rt, "dev_a")
	v06AwaitGood(t, rt, "dev_b")
}

func TestV06PublishFailureRestoresPreviousChannels(t *testing.T) {
	portA, _ := v03Slave(t, func(request []byte) []byte { return v03ReadReply(request, 7) })
	portB, _ := v03Slave(t, func(request []byte) []byte { return v03ReadReply(request, 8) })
	dir := t.TempDir()
	persistence, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer persistence.Close()
	old := v06Bundle(portA, portB)
	old.Revision = 1
	payload, _ := json.Marshal(old)
	if _, _, err := persistence.EnsureFirstRevision(t.Context(), 1, payload, "test", time.Now()); err != nil {
		t.Fatal(err)
	}
	rt, err := app.NewRuntime(t.Context(), old, nil, app.WithStorage(persistence))
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	v06AwaitGood(t, rt, "dev_a")
	v06AwaitGood(t, rt, "dev_b")
	before, _ := rt.Scheduler.ChannelStats("ch_a")

	candidate := v06Bundle(portA, portB)
	// A port that was just released has no listener: the preflight open fails
	// and the publication must roll the stopped channel back.
	candidate.Channels[0].Network.Port = closedPort(t)
	candidatePayload, _ := json.Marshal(candidate)
	service := app.NewConfigService(rt, persistence, app.NewPublisher(rt, persistence, nil))
	if _, err := service.SaveDraft(t.Context(), 1, candidatePayload); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Publish(t.Context(), "unreachable channel"); err == nil {
		t.Fatal("publish with an unreachable channel succeeded")
	}
	if rt.CurrentBundle().Revision != 1 {
		t.Fatalf("runtime adopted the failed bundle: %+v", rt.CurrentBundle())
	}
	active, found, err := persistence.ActiveRevision(t.Context())
	if err != nil || !found || active.Revision != 1 {
		t.Fatalf("active revision after failure = %+v, %t, %v", active, found, err)
	}
	records, _, err := persistence.ListRevisions(t.Context(), 10, 0)
	if err != nil || len(records) != 2 || records[0].Status != storage.RevisionStatusFailed {
		t.Fatalf("revisions = %+v, %v", records, err)
	}
	restored, ok := rt.Scheduler.ChannelStats("ch_a")
	if !ok || !restored.Connected {
		t.Fatalf("channel A was not restored: %+v", restored)
	}
	time.Sleep(100 * time.Millisecond)
	after, _ := rt.Scheduler.ChannelStats("ch_a")
	if !after.Connected || after.Transactions <= restored.Transactions {
		t.Fatalf("channel A did not resume after failed publish: restored=%+v after=%+v (before %+v)",
			restored, after, before)
	}
	v06AwaitGood(t, rt, "dev_a")
	v06AwaitGood(t, rt, "dev_b")
}

func TestV06PublishFailureAfterDeviceSwapRestoresOwnership(t *testing.T) {
	portA, _ := v03Slave(t, func(request []byte) []byte { return v03ReadReply(request, 7) })
	portB, _ := v03Slave(t, func(request []byte) []byte { return v03ReadReply(request, 8) })
	busy, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	persistence, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer persistence.Close()
	old := v06Bundle(portA, portB)
	old.Revision = 1
	payload, err := json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := persistence.EnsureFirstRevision(t.Context(), 1, payload, "initial", time.Now()); err != nil {
		t.Fatal(err)
	}
	rt, err := app.NewRuntime(t.Context(), old, nil, app.WithStorage(persistence))
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	v06AwaitGood(t, rt, "dev_a")
	v06AwaitGood(t, rt, "dev_b")

	next := v06Bundle(portA, portB)
	next.Devices[0].ChannelID, next.Devices[1].ChannelID = "ch_b", "ch_a"
	next.ModbusSlave = config.ModbusSlave{Enabled: true, UnitID: 1, ListenAddr: busy.Addr().String()}
	if _, err := app.NewPublisher(rt, persistence, nil).Publish(t.Context(), next, "occupied slave listener"); err == nil {
		t.Fatal("publish succeeded with an occupied slave listener")
	}
	since := time.Now()
	deadline := since.Add(3 * time.Second)
	for {
		a, _ := rt.Store.Get("dev_a", "pt_value")
		b, _ := rt.Store.Get("dev_b", "pt_value")
		if a.SampledAt.After(since) && b.SampledAt.After(since) && a.EngValue == uint16(7) && b.EngValue == uint16(8) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("device assignments were not restored: dev_a=%+v dev_b=%+v", a, b)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func closedPort(t *testing.T) int {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return port
}

var _ api.ConfigService = (*app.ConfigService)(nil)
var _ api.ManualTXService = (*app.Runtime)(nil)
var _ api.ForwardReporter = (*app.Runtime)(nil)
