package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/diagnostics"
)

const preciseCounter uint64 = 9007199254740993

type apiSample struct {
	DeviceID   string          `json:"device_id"`
	PointID    string          `json:"point_id"`
	Quality    string          `json:"quality"`
	Value      json.RawMessage `json:"value"`
	ValueStr   string          `json:"value_str"`
	Raw        json.RawMessage `json:"raw_value"`
	LastGood   json.RawMessage `json:"last_good_value"`
	LastGoodAt time.Time       `json:"last_good_at"`
	SampledAt  time.Time       `json:"sampled_at"`
}

type apiPage[T any] struct {
	Items      []T    `json:"items"`
	NextCursor string `json:"next_cursor"`
	HasMore    bool   `json:"has_more"`
}

func TestCLIAPIWithModbusSlave(t *testing.T) {
	port := startAPIModbusSlave(t)
	bundle, err := config.Load("../../examples/basic-config.json")
	if err != nil {
		t.Fatal(err)
	}
	bundle.Channels[0].Network.Port = port
	bundle.Templates[0].Tasks[0].Quantity = 5
	bundle.Templates[0].Points[1].DataType = "uint64"
	data, err := bundle.Export()
	if err != nil {
		t.Fatal(err)
	}
	cfg := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(cfg, data, 0600); err != nil {
		t.Fatal(err)
	}
	base := startCLIAPI(t, cfg)
	client := &http.Client{Timeout: time.Second}

	var page apiPage[apiSample]
	deadline := time.Now().Add(3 * time.Second)
	for {
		getAPI(t, client, base+"/points?device_id=dev_meter&quality=good&limit=1", &page)
		if len(page.Items) != 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no good points from Modbus acquisition")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(page.Items) != 1 || !page.HasMore || page.NextCursor == "" {
		t.Fatalf("first point page: %+v", page)
	}
	assertAPISample(t, page.Items[0], "pt_voltage", "230", "2300")
	getAPI(t, client, base+"/points?device_id=dev_meter&quality=good&limit=1&cursor="+url.QueryEscape(page.NextCursor), &page)
	if len(page.Items) != 1 || !page.HasMore || page.NextCursor == "" {
		t.Fatalf("second point page: %+v", page)
	}
	assertAPISample(t, page.Items[0], "pt_counter", "9007199254740993", "9007199254740993")
	getAPI(t, client, base+"/points?device_id=dev_meter&quality=good&limit=1&cursor="+url.QueryEscape(page.NextCursor), &page)
	if len(page.Items) != 1 || page.HasMore || page.NextCursor != "" {
		t.Fatalf("last point page: %+v", page)
	}
	virtual := page.Items[0]
	if virtual.PointID != "vpt_high_voltage" || virtual.Quality != "good" || string(virtual.Value) != "false" || virtual.ValueStr != "false" {
		t.Fatalf("virtual boolean point: %+v", virtual)
	}
	var counter apiSample
	getAPI(t, client, base+"/points/dev_meter/pt_counter", &counter)
	assertAPISample(t, counter, "pt_counter", "9007199254740993", "9007199254740993")
	var all apiPage[json.RawMessage]
	getAPI(t, client, base+"/points", &all)
	if len(all.Items) != 3 || all.HasMore || all.NextCursor != "" {
		t.Fatalf("all points page: %+v", all)
	}
	getAPI(t, client, base+"/points?device_id=dev_missing", &all)
	if all.Items == nil || len(all.Items) != 0 || all.HasMore {
		t.Fatalf("device filter should yield an empty items array: %+v", all)
	}
	getAPI(t, client, base+"/points?quality=stale", &all)
	if all.Items == nil || len(all.Items) != 0 || all.HasMore {
		t.Fatalf("quality filter should yield an empty items array: %+v", all)
	}

	var health struct {
		Status          string `json:"status"`
		Version         string `json:"version"`
		ActiveRevision  int64  `json:"active_revision"`
		Uptime          *int64 `json:"uptime_sec"`
		StorageDegraded *bool  `json:"storage_degraded"`
	}
	getAPI(t, client, base+"/health", &health)
	if health.Status != "ok" || health.Version != version || health.ActiveRevision != bundle.Revision ||
		health.Uptime == nil || *health.Uptime < 0 || health.StorageDegraded == nil || *health.StorageDegraded {
		t.Fatalf("health: %+v", health)
	}
	var metrics struct {
		RSSMB             *float64 `json:"rss_mb"`
		DiskFreeMB        *float64 `json:"disk_free_mb"`
		Goroutines        int      `json:"goroutines"`
		DroppedRuleEvents *uint64  `json:"dropped_rule_events"`
		ForwardBacklog    *uint64  `json:"forward_backlog"`
		Channels          []struct {
			ChannelID    string   `json:"channel_id"`
			Connected    bool     `json:"connected"`
			Transactions uint64   `json:"transactions"`
			TimeoutRate  *float64 `json:"timeout_rate"`
			CRCErrorRate *float64 `json:"crc_error_rate"`
		} `json:"channels"`
	}
	getAPI(t, client, base+"/metrics", &metrics)
	if metrics.Goroutines <= 0 || metrics.DroppedRuleEvents == nil || *metrics.DroppedRuleEvents != 0 ||
		metrics.ForwardBacklog == nil || *metrics.ForwardBacklog != 0 || len(metrics.Channels) != 1 {
		t.Fatalf("metrics: %+v", metrics)
	}
	channel := metrics.Channels[0]
	if channel.ChannelID != "ch_tcp" || !channel.Connected || channel.Transactions < 1 ||
		channel.TimeoutRate == nil || *channel.TimeoutRate != 0 || channel.CRCErrorRate == nil || *channel.CRCErrorRate != 0 {
		t.Fatalf("channel metrics: %+v", channel)
	}

	var statuses apiPage[struct {
		EntityType          string    `json:"entity_type"`
		ChannelID           string    `json:"channel_id"`
		DeviceID            string    `json:"device_id"`
		Status              string    `json:"status"`
		Online              bool      `json:"online"`
		ConsecutiveFailures *int      `json:"consecutive_failures"`
		LastSuccessAt       time.Time `json:"last_success_at"`
	}]
	getAPI(t, client, base+"/devices/status", &statuses)
	if len(statuses.Items) != 2 || statuses.HasMore || statuses.Items[0].EntityType != "channel" ||
		statuses.Items[1].EntityType != "device" || statuses.Items[1].DeviceID != "dev_meter" {
		t.Fatalf("status page: %+v", statuses)
	}
	for _, status := range statuses.Items {
		if status.ChannelID != "ch_tcp" || status.Status != "online" || !status.Online ||
			status.ConsecutiveFailures == nil || *status.ConsecutiveFailures != 0 || status.LastSuccessAt.IsZero() {
			t.Fatalf("status: %+v", status)
		}
	}

	const framesURL = "/diagnostics/frames?channel_id=ch_tcp&device_id=dev_meter&result=ok&limit=1"
	var frames apiPage[diagnostics.Frame]
	getAPI(t, client, base+framesURL, &frames)
	if len(frames.Items) != 1 || !frames.HasMore || frames.NextCursor == "" {
		t.Fatalf("first diagnostic page: %+v", frames)
	}
	rx := frames.Items[0]
	getAPI(t, client, base+framesURL+"&cursor="+url.QueryEscape(frames.NextCursor), &frames)
	if len(frames.Items) != 1 {
		t.Fatalf("second diagnostic page: %+v", frames)
	}
	tx := frames.Items[0]
	for _, frame := range []diagnostics.Frame{rx, tx} {
		if frame.ChannelID != "ch_tcp" || frame.DeviceID != "dev_meter" || frame.TaskID != "task_read" ||
			frame.Result != diagnostics.ResultOK || frame.Hex == "" {
			t.Fatalf("diagnostic frame: %+v", frame)
		}
	}
	if rx.Direction != diagnostics.DirectionRX || tx.Direction != diagnostics.DirectionTX || tx.Seq+1 != rx.Seq {
		t.Fatalf("expected consecutive RX/TX in reverse order: %+v, %+v", rx, tx)
	}
	getAPI(t, client, base+"/diagnostics/frames?result=timeout", &frames)
	if frames.Items == nil || len(frames.Items) != 0 {
		t.Fatalf("diagnostic filter should yield an empty items array: %+v", frames)
	}

	for _, tc := range []struct {
		method, path string
		status       int
		code, field  string
	}{
		{"GET", "/points?quality=unknown", 400, "INVALID_ARGUMENT", "quality"},
		{"GET", "/points?limit=1001", 400, "INVALID_ARGUMENT", "limit"},
		{"GET", "/points?cursor=-1", 400, "INVALID_ARGUMENT", "cursor"},
		{"GET", "/diagnostics/frames?result=unknown", 400, "INVALID_ARGUMENT", "result"},
		{"GET", "/points/dev_meter/pt_missing", 404, "NOT_FOUND", ""},
		{"GET", "/missing", 404, "NOT_FOUND", ""},
		{"POST", "/points", 405, "METHOD_NOT_ALLOWED", ""},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			var body struct {
				Error struct {
					Code    string `json:"code"`
					Message string `json:"message"`
					Details []struct {
						Path    string `json:"path"`
						Message string `json:"message"`
					} `json:"details"`
				} `json:"error"`
			}
			requestAPI(t, client, tc.method, base+tc.path, tc.status, &body)
			if body.Error.Code != tc.code || body.Error.Message == "" || body.Error.Details == nil ||
				(tc.field != "" && (len(body.Error.Details) != 1 || body.Error.Details[0].Path != tc.field || body.Error.Details[0].Message == "")) {
				t.Fatalf("invalid error envelope: %+v", body)
			}
		})
	}
}

func assertAPISample(t *testing.T, sample apiSample, id, value, raw string) {
	t.Helper()
	if sample.DeviceID != "dev_meter" || sample.PointID != id || sample.Quality != "good" ||
		string(sample.Value) != value || sample.ValueStr != value || string(sample.Raw) != raw ||
		string(sample.LastGood) != value || sample.LastGoodAt.IsZero() || !sample.LastGoodAt.Equal(sample.SampledAt) {
		t.Fatalf("expected %s, good value %s and raw %s, got %+v", id, value, raw, sample)
	}
}

func getAPI(t *testing.T, client *http.Client, url string, dest any) {
	t.Helper()
	requestAPI(t, client, http.MethodGet, url, http.StatusOK, dest)
}

func requestAPI(t *testing.T, client *http.Client, method, url string, wantStatus int, dest any) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if got := resp.Header.Get("Content-Type"); got != "application/json; charset=utf-8" || resp.StatusCode != wantStatus {
		t.Fatalf("%s %s = %d %q, want %d JSON: %s", method, url, resp.StatusCode, got, wantStatus, data)
	}
	if err := json.Unmarshal(data, dest); err != nil {
		t.Fatalf("%s %s: %v: %s", method, url, err, data)
	}
}

type logWriter func(p []byte) (int, error)

func (w logWriter) Write(p []byte) (int, error) { return w(p) }

func startCLIAPI(t *testing.T, cfg string) string {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	started := make(chan string, 1)
	finished := make(chan struct{})
	var exitCode int
	var startError string
	writer := logWriter(func(p []byte) (int, error) {
		var line map[string]string
		if json.Unmarshal(p, &line) == nil && line["msg"] == "edgelink started" {
			started <- line["listen"]
		}
		if line["msg"] == "edgelink failed" {
			startError = line["error"]
		}
		return len(p), nil
	})
	go func() {
		defer close(finished)
		exitCode = run(ctx, []string{"-config", cfg, "-listen", "127.0.0.1:0"}, io.Discard, writer)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-finished:
			if exitCode != 0 {
				t.Errorf("CLI exit code %d: %s", exitCode, startError)
			}
		case <-time.After(6 * time.Second):
			t.Error("CLI did not shut down")
		}
	})

	select {
	case addr := <-started:
		return "http://" + addr + "/api/v1"
	case <-finished:
		t.Fatalf("CLI exited before startup with code %d: %s", exitCode, startError)
	case <-time.After(3 * time.Second):
		t.Fatal("CLI did not start")
	}
	return ""
}

func startAPIModbusSlave(t *testing.T) int {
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
		for {
			var request [12]byte
			if _, err := io.ReadFull(conn, request[:]); err != nil {
				return
			}
			if binary.BigEndian.Uint16(request[2:4]) != 0 || binary.BigEndian.Uint16(request[4:6]) != 6 ||
				request[6] != 1 || request[7] != 3 || binary.BigEndian.Uint16(request[8:10]) != 0 ||
				binary.BigEndian.Uint16(request[10:12]) != 5 {
				t.Errorf("unexpected API fixture Modbus request: %x", request)
				return
			}
			frame := append([]byte(nil), request[:8]...)
			frame[5] = 13
			frame = binary.BigEndian.AppendUint16(append(frame, 10), 2300)
			frame = binary.BigEndian.AppendUint64(frame, preciseCounter)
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
