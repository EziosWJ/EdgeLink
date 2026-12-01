package app_test

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/api"
	"github.com/EziosWJ/EdgeLink/internal/app"
	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/point"
)

func TestRuntimePublishesCrossTaskAcquisitionOrder(t *testing.T) {
	rt := startRuntime(t, func(address uint16, _ int) (uint16, bool) {
		return address, true
	})
	rules := rt.Bus.SubscribeRules(t.Context())
	snapshots := rt.Bus.SubscribeSnapshots(t.Context())
	tasks := []string{"task_low", "task_high", "task_low"}
	for _, task := range tasks {
		if err := rt.Scheduler.TriggerTask(t.Context(), "dev_meter", task); err != nil {
			t.Fatal(err)
		}
	}
	for i, task := range tasks {
		batch := runtimeBatch(t, rules)
		wantValue := uint16(i % 2)
		if len(batch.Values) != 1 || batch.ChannelID != "ch_tcp" || batch.DeviceID != "dev_meter" || batch.TaskID != task ||
			batch.Values[0].EngValue != wantValue || batch.Values[0].Quality != point.QualityGood ||
			batch.Values[0].Revision != uint64(i+1) || !batch.SampledAt.Equal(batch.Values[0].SampledAt) {
			t.Fatalf("acquisition %d: %+v", i, batch)
		}
	}
	for i, task := range tasks {
		batch := runtimeBatch(t, snapshots)
		if batch.TaskID != task || len(batch.Values) != 1 || batch.Values[0].Revision != uint64(i+1) {
			t.Fatalf("snapshot %d: %+v", i, batch)
		}
	}
	rt.Close()
	for _, subscription := range []<-chan event.PointBatchEvent{rules, snapshots} {
		select {
		case _, ok := <-subscription:
			if ok {
				t.Fatal("runtime left an unexpected delivery at shutdown")
			}
		case <-time.After(3 * time.Second):
			t.Fatal("runtime left a subscription open")
		}
	}
}

func TestRuntimeChannelDisconnectMarksAllPointsBadComm(t *testing.T) {
	port := startRuntimeModbusSlave(t, func(address uint16, request int) (uint16, bool) {
		return 10 + address, request < 3
	})
	bundle := runtimeBundle(port)
	bundle.Templates[0].VirtualPoints = []config.VirtualPoint{
		{ID: "pt_total", DataType: "uint16", Source: "expression", Expression: "pt_low + pt_high", DependsOn: []string{"pt_low", "pt_high"}},
		{ID: "pt_twice", DataType: "uint16", Source: "expression", Expression: "pt_total * 2", DependsOn: []string{"pt_total"}},
	}
	rt := launchRuntime(t, t.Context(), bundle)
	rules := rt.Bus.SubscribeRules(t.Context())
	for i, task := range []string{"task_low", "task_high"} {
		if err := rt.Scheduler.TriggerTask(t.Context(), "dev_meter", task); err != nil {
			t.Fatal(err)
		}
		batch := runtimeBatch(t, rules)
		wantCount := 1 + 2*i
		if len(batch.Values) != wantCount {
			t.Fatalf("initial %s: %+v", task, batch)
		}
		for _, value := range batch.Values {
			if value.Quality != point.QualityGood {
				t.Fatalf("initial %s: %+v", task, batch)
			}
		}
	}
	before := rt.Store.Snapshot()
	if err := rt.Scheduler.TriggerTask(t.Context(), "dev_meter", "task_low"); err != nil {
		t.Fatal(err)
	}
	failure := runtimeBatch(t, rules)
	if stats, _ := rt.Scheduler.ChannelStats("ch_tcp"); stats.Connected {
		t.Fatalf("mock closed the connection but channel is connected: %+v", stats)
	}
	assertCommunicationLoss(t, before, rt.Store.Snapshot(), failure, "")
}

func TestRuntimeDeviceOfflineDegradesOnlyThatDevice(t *testing.T) {
	listener, err := net.ListenPacket("udp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		for attempt := 1; ; attempt++ {
			var request [256]byte
			n, peer, err := listener.ReadFrom(request[:])
			if err != nil {
				return
			}
			if n != 8 || request[1] != 3 || binary.BigEndian.Uint16(request[4:6]) != 1 ||
				modbus.CRC16(request[:6]) != binary.LittleEndian.Uint16(request[6:8]) {
				t.Errorf("unexpected UDP Modbus request: %x", request[:n])
				return
			}
			if attempt > 3 && request[0] == 1 {
				continue
			}
			frame := []byte{request[0], 3, 2, 0, 10 + request[3]}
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
	bundle := runtimeBundle(listener.LocalAddr().(*net.UDPAddr).Port)
	bundle.Channels[0].Mode = "rtu_over_udp"
	bundle.Channels[0].Timing.OfflineFailThreshold = 1
	bundle.Channels[0].Timing.OfflineProbeIntervalMS = 5000
	bundle.Channels[0].Timing.ReadTimeoutMS = 100
	other := bundle.Devices[0]
	other.ID, other.SlaveID = "dev_other", 2
	bundle.Devices = append(bundle.Devices, other)
	rt := launchRuntime(t, t.Context(), bundle)
	rules := rt.Bus.SubscribeRules(t.Context())
	for _, acquisition := range [][2]string{{"dev_meter", "task_low"}, {"dev_meter", "task_high"}, {"dev_other", "task_high"}} {
		if err := rt.Scheduler.TriggerTask(t.Context(), acquisition[0], acquisition[1]); err != nil {
			t.Fatal(err)
		}
		if batch := runtimeBatch(t, rules); len(batch.Values) != 1 || batch.Values[0].Quality != point.QualityGood {
			t.Fatalf("initial %v: %+v", acquisition, batch)
		}
	}
	before := rt.Store.Snapshot()
	channelBefore, _ := rt.Scheduler.ChannelStats("ch_tcp")
	if err := rt.Scheduler.TriggerTask(t.Context(), "dev_meter", "task_low"); err != nil {
		t.Fatal(err)
	}
	failure := runtimeBatch(t, rules)
	if stats, _ := rt.Scheduler.ChannelStats("ch_tcp"); !stats.Connected || stats.ConsecutiveFailures != 1 ||
		stats.LastSuccessAt.IsZero() || !stats.LastSuccessAt.Equal(channelBefore.LastSuccessAt) {
		t.Fatalf("UDP channel status after a device failed to reply: before %+v, after %+v", channelBefore, stats)
	}
	if health, _ := rt.Scheduler.DeviceHealth("dev_meter"); health.State != "offline" || health.ConsecutiveFailures != 1 || health.LastSuccessAt.IsZero() {
		t.Fatalf("device health after timeout: %+v", health)
	}
	assertCommunicationLoss(t, before, rt.Store.Snapshot(), failure, "dev_meter")
	if err := rt.Scheduler.TriggerTask(t.Context(), "dev_other", "task_low"); err != nil {
		t.Fatal(err)
	}
	if batch := runtimeBatch(t, rules); len(batch.Values) != 1 || batch.DeviceID != "dev_other" || batch.Values[0].Quality != point.QualityGood {
		t.Fatalf("independent device poll after timeout: %+v", batch)
	}
	if stats, _ := rt.Scheduler.ChannelStats("ch_tcp"); stats.ConsecutiveFailures != 0 || !stats.LastSuccessAt.After(channelBefore.LastSuccessAt) {
		t.Fatalf("UDP channel status after communication succeeded: %+v", stats)
	}
}

func assertCommunicationLoss(t *testing.T, before, after []point.PointValue, event event.PointBatchEvent, affectedDevice string) {
	t.Helper()
	published := make(map[string]point.PointValue)
	for _, value := range event.Values {
		published[value.DeviceID+"."+value.PointID] = value
	}
	for i, value := range after {
		if affectedDevice != "" && affectedDevice != value.DeviceID {
			if value != before[i] {
				t.Errorf("unaffected point changed: before %+v, after %+v", before[i], value)
			}
			continue
		}
		delivered := published[value.DeviceID+"."+value.PointID]
		if value.Quality != point.QualityBadComm || value.LastGoodValue != before[i].LastGoodValue ||
			!value.LastGoodAt.Equal(before[i].LastGoodAt) || delivered != value {
			t.Errorf("%s after communication loss = %+v, want bad_comm and prior last good in store and event; event = %+v", value.PointID, value, event)
		}
	}
}

func TestAPIChannelLastSuccessSurvivesFrameEviction(t *testing.T) {
	respond := func(address uint16, _ int) (uint16, bool) { return address + 1, true }
	bundle := runtimeBundle(startRuntimeModbusSlave(t, respond))
	bundle.System.DiagRingCapacity = 2
	otherChannel := bundle.Channels[0]
	otherChannel.ID = "ch_other"
	network := *otherChannel.Network
	network.Port = startRuntimeModbusSlave(t, respond)
	otherChannel.Network = &network
	bundle.Channels = append(bundle.Channels, otherChannel)
	otherDevice := bundle.Devices[0]
	otherDevice.ID, otherDevice.ChannelID = "dev_other", "ch_other"
	bundle.Devices = append(bundle.Devices, otherDevice)
	rt := launchRuntime(t, t.Context(), bundle)
	rules := rt.Bus.SubscribeRules(t.Context())
	handler := api.NewHandler(bundle, rt.Store, rt.Scheduler, rt.Diagnostics, rt.Bus, "test")

	poll := func(device string) {
		t.Helper()
		if err := rt.Scheduler.TriggerTask(t.Context(), device, "task_low"); err != nil {
			t.Fatal(err)
		}
		batch := runtimeBatch(t, rules)
		if batch.DeviceID != device || len(batch.Values) != 1 || batch.Values[0].Quality != point.QualityGood {
			t.Fatalf("poll %s: %+v", device, batch)
		}
	}
	channelStatus := func() (bool, time.Time) {
		t.Helper()
		request := httptest.NewRequest(http.MethodGet, "/api/v1/devices/status", nil)
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		var payload struct {
			Items []struct {
				EntityType    string    `json:"entity_type"`
				ChannelID     string    `json:"channel_id"`
				Online        bool      `json:"online"`
				LastSuccessAt time.Time `json:"last_success_at"`
			} `json:"items"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &payload); err != nil || recorder.Code != http.StatusOK {
			t.Fatalf("device status HTTP %d: %s, decode error %v", recorder.Code, recorder.Body, err)
		}
		for _, row := range payload.Items {
			if row.EntityType == "channel" && row.ChannelID == "ch_tcp" {
				return row.Online, row.LastSuccessAt
			}
		}
		t.Fatalf("no status for ch_tcp: %s", recorder.Body)
		return false, time.Time{}
	}
	poll("dev_meter")
	online, before := channelStatus()
	if !online || before.IsZero() {
		t.Fatalf("channel after a successful poll: online=%t last_success_at=%v", online, before)
	}
	poll("dev_other")
	online, after := channelStatus()
	if !online || !after.Equal(before) {
		t.Fatalf("another channel evicted ch_tcp frames: online=%t last_success_at=%v, want online with last_success_at=%v", online, after, before)
	}
}

func startRuntime(t *testing.T, response func(address uint16, request int) (uint16, bool)) *app.Runtime {
	t.Helper()
	return launchRuntime(t, t.Context(), runtimeBundle(startRuntimeModbusSlave(t, response)))
}

func startRuntimeModbusSlave(t *testing.T, response func(address uint16, request int) (uint16, bool)) int {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	var server sync.WaitGroup
	server.Add(1)
	go func() {
		defer server.Done()
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
		defer stop()
		for nth := 1; ; nth++ {
			var request [12]byte
			if _, err := io.ReadFull(conn, request[:]); err != nil {
				return
			}
			if binary.BigEndian.Uint16(request[2:4]) != 0 || binary.BigEndian.Uint16(request[4:6]) != 6 ||
				request[6] != 1 || request[7] != 3 || binary.BigEndian.Uint16(request[10:12]) != 1 {
				t.Errorf("unexpected Modbus request: %x", request)
				return
			}
			value, reply := response(binary.BigEndian.Uint16(request[8:10]), nth)
			if !reply {
				return
			}
			frame := append([]byte(nil), request[:8]...)
			frame[5] = 5
			frame = append(frame, 2)
			frame = binary.BigEndian.AppendUint16(frame, value)
			if _, err := conn.Write(frame); err != nil {
				return
			}
		}
	}()
	t.Cleanup(func() {
		cancel()
		_ = listener.Close()
		server.Wait()
	})

	return listener.Addr().(*net.TCPAddr).Port
}

func runtimeBundle(port int) *config.Bundle {
	zero := 0
	return &config.Bundle{
		SchemaVersion: 1,
		System:        config.System{HistoryMaxMB: 16, ForwardQueueMaxMB: 8},
		Channels: []config.Channel{{
			ID: "ch_tcp", Enabled: true, Mode: "tcp",
			Network: &config.Network{Host: "127.0.0.1", Port: port},
			Timing:  config.Timing{ReadRetries: &zero, InterTxGapMS: &zero, ReconnectBackoffMinMS: 5000},
		}},
		Templates: []config.DeviceTemplate{{
			ID: "tpl_meter", Version: "1.0.0",
			Tasks: []config.Task{
				{ID: "task_low", Enabled: true, Mode: "event", FunctionCode: 3, Quantity: 1},
				{ID: "task_high", Enabled: true, Mode: "event", FunctionCode: 3, StartAddress: 1, Quantity: 1},
			},
			Points: []config.Point{
				{ID: "pt_low", TaskID: "task_low", DataType: "uint16"},
				{ID: "pt_high", TaskID: "task_high", Address: 1, DataType: "uint16"},
			},
		}},
		Devices: []config.DeviceInstance{{
			ID: "dev_meter", Enabled: true, ChannelID: "ch_tcp", SlaveID: 1, TemplateID: "tpl_meter", TemplateVersion: "1.0.0",
		}},
	}
}

func launchRuntime(t *testing.T, ctx context.Context, bundle *config.Bundle) *app.Runtime {
	t.Helper()
	rt, err := app.NewRuntime(ctx, bundle, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rt.Close)
	return rt
}

func runtimeBatch(t *testing.T, updates <-chan event.PointBatchEvent) event.PointBatchEvent {
	t.Helper()
	select {
	case batch, ok := <-updates:
		if !ok {
			t.Fatal("runtime closed before publishing")
		}
		return batch
	case <-time.After(3 * time.Second):
		t.Fatal("runtime did not publish")
		return event.PointBatchEvent{}
	}
}
