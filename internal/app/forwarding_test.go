//go:build linux

package app_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/api"
	"github.com/EziosWJ/EdgeLink/internal/app"
	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/storage"
	"github.com/creack/pty"
	"golang.org/x/sys/unix"
)

func TestForwardingLifecycle(t *testing.T) {
	master, dev, e := pty.Open()
	if e != nil {
		t.Fatal(e)
	}
	defer master.Close()
	defer dev.Close()
	b := runtimeBundle(1502)
	b.Channels[0].Enabled = false
	k := 0.5
	b.Templates[0].Points[0].Scale = &k
	b.ModbusSlave = config.ModbusSlave{Enabled: true, ListenAddr: "127.0.0.1:0", UnitID: 1, Mappings: []config.SlaveMapping{{ID: "m1", RegisterType: "holding", DataType: "float32", ByteOrder: "ABCD", SourcePoint: "dev_meter.pt_low", Access: "ro"}}}
	b.ModbusRTUSlave = config.ModbusRTUSlave{Enabled: true, Port: dev.Name(), UnitID: 1, BaudRate: 9600, DataBits: 8, Parity: "N", StopBits: 1}
	quality := 20
	b.ModbusSlave.Mappings[0].QualityRegister = &quality
	rt := launchRuntime(t, t.Context(), b)
	rt.Store.ApplyTask("dev_meter", "task_low", modbus.TransactionResult{Response: modbus.Response{Function: 3, Data: []byte{1, 185}}}, time.Now())
	req := []byte{1, 3, 0, 0, 0, 2}
	want := []byte{1, 3, 4, 0x43, 0x5c, 0x80, 0}
	tcp := func() {
		c, e := net.DialTimeout("tcp", rt.Slave.Addr().String(), time.Second)
		if e != nil {
			t.Fatal(e)
		}
		defer c.Close()
		c.SetDeadline(time.Now().Add(time.Second))
		c.Write(append([]byte{0, 1, 0, 0, 0, 6}, req...))
		buf := make([]byte, 13)
		if _, e = io.ReadFull(c, buf); e != nil || !bytes.Equal(buf[6:], want) {
			t.Fatalf("TCP %x %v", buf, e)
		}
		w := httptest.NewRecorder()
		api.NewHandlerWithOptions(api.Services{Forward: rt}).ServeHTTP(w, httptest.NewRequest("GET", "/api/v1/forwarding/status", nil))
		if !bytes.Contains(w.Body.Bytes(), []byte(`"clients":1,"requests":1`)) {
			t.Fatal(w.Body.String())
		}
	}
	crc := func(p []byte) []byte { return binary.LittleEndian.AppendUint16(p, modbus.CRC16(p)) }
	rtu := func(in, out []byte) {
		if _, err := master.Write(in); err != nil {
			t.Fatal(err)
		}
		ms := 500
		if out == nil {
			ms = 45
		}
		n, err := unix.Poll([]unix.PollFd{{Fd: int32(master.Fd()), Events: unix.POLLIN}}, ms)
		if err != nil || (n == 0) != (out == nil) {
			t.Fatalf("poll %d %v %x %+v", n, err, in, rt.RTU.Status())
		}
		if out != nil {
			buf := make([]byte, 256)
			n, e := master.Read(buf)
			if e != nil || !bytes.Equal(buf[:n], crc(out)) {
				t.Fatalf("RTU %x %v", buf[:n], e)
			}
		}
	}
	tcp()
	rtu(crc(req), want)
	rtu(append(req, 0, 0), nil)
	rtu(crc([]byte{2, 3, 0, 0, 0, 2}), nil)
	rtu(crc([]byte{0, 6, 0, 0, 0, 2}), nil)
	rtu(crc([]byte{1, 6, 0, 0, 0, 2}), []byte{1, 0x86, 1})
	old := rt.RTU
	busy, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	defer busy.Close()
	next := *b
	next.ModbusSlave.ListenAddr = busy.Addr().String()
	if _, err := rt.ApplyBundle(t.Context(), &next); err == nil || rt.CurrentBundle() != b {
		t.Fatal("conflict accepted")
	}
	tcp()
	next.ModbusSlave.Enabled = false
	if _, err := rt.ApplyBundle(t.Context(), &next); err != nil || rt.Slave != nil || old != rt.RTU {
		t.Fatal("disable TCP", err)
	}
	rtu(crc(req), want)
	rt.Store.MarkCommunicationLoss("ch_tcp", "dev_meter")
	rtu(crc(req), want)
	p, _ := rt.Store.Get("dev_meter", "pt_low")
	t.Log("offline", p.Quality, p.EngValue)
	rtu(crc([]byte{1, 4, 0, 20, 0, 1}), []byte{1, 4, 2, 0, 2})
	rt.Store.ApplyTask("dev_meter", "task_low", modbus.TransactionResult{Response: modbus.Response{Function: 3, Data: []byte{1, 185}}}, time.Now())
	rtu(crc([]byte{1, 4, 0, 20, 0, 1}), []byte{1, 4, 2, 0, 0})
	if _, err := rt.ApplyBundle(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	tcp()
}

func TestForwardingDraftPublishRollback(t *testing.T) {
	ctx := t.Context()
	db, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	b := runtimeBundle(1502)
	b.Channels[0].Enabled = false
	encode := func(v any) []byte {
		data, e := json.Marshal(v)
		if e != nil {
			t.Fatal(e)
		}
		return data
	}
	initial := encode(b)
	if bytes.Contains(initial, []byte("opcua_server")) || bytes.Contains(initial, []byte("modbus_rtu_slave")) {
		t.Fatal("old bundle changed")
	}
	b.Revision, _, err = db.EnsureFirstRevision(ctx, 1, initial, "legacy", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	rt, err := app.NewRuntime(ctx, b, nil, app.WithStorage(db))
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	svc := app.NewConfigService(rt, db, app.NewPublisher(rt, db, nil))
	master, dev, err := pty.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer master.Close()
	defer dev.Close()
	next := *b
	next.ModbusRTUSlave = config.ModbusRTUSlave{Enabled: true, Port: dev.Name(), BaudRate: 9600, Parity: "N", DataBits: 8, StopBits: 1, UnitID: 1}
	next.OPCUAServer = config.OPCUAServer{Enabled: true, ListenAddr: "127.0.0.1:0", EndpointPath: "/edgelink", SecurityMode: "None", AllowAnonymous: true, Nodes: []config.OPCUANode{{ID: "n1", SourcePoint: "dev_meter.pt_low"}}}
	if _, err = svc.SaveDraft(ctx, b.Revision, encode(next)); err != nil || rt.UA != nil || rt.RTU != nil {
		t.Fatal("draft", err)
	}
	plan, err := svc.DiffDraft(ctx)
	if err != nil || !plan.ModbusRTUSlaveChanged || !plan.OPCUAServerChanged || plan.ModbusSlaveChanged {
		t.Fatal(plan, err)
	}
	published, err := svc.Publish(ctx, "enable")
	if err != nil || rt.UA == nil || rt.RTU == nil || rt.Slave != nil {
		t.Fatal("publish", err)
	}
	old := rt.RTU
	next.OPCUAServer.SecurityMode = "SignAndEncrypt"
	next.OPCUAServer.CertificateRef = "missing"
	t.Setenv("EDGELINK_OPCUA_PKI", t.TempDir())
	if _, err = svc.SaveDraft(ctx, published.Revision, encode(next)); err != nil {
		t.Fatal(err)
	}
	if _, err = svc.Publish(ctx, "fail"); err == nil || !strings.Contains(err.Error(), "opcua_server.certificate_ref") || rt.UA == nil || rt.RTU != old || rt.CurrentBundle().Revision != published.Revision {
		t.Fatal("restore", err)
	}
	if _, err = svc.Rollback(ctx, b.Revision); err != nil || rt.UA != nil || rt.RTU != nil {
		t.Fatal("rollback", err)
	}
	if _, err = svc.Rollback(ctx, published.Revision); err != nil || rt.UA == nil || rt.RTU == nil {
		t.Fatal("re-enable", err)
	}
}

func TestForwardingTargets(t *testing.T) {
	db, e := storage.Open(t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	udp, e := net.ListenPacket("udp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	defer udp.Close()
	var fail atomic.Bool
	fail.Store(true)
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			http.Error(w, "response-must-stay-private", 503)
			return
		}
		w.WriteHeader(204)
	}))
	defer endpoint.Close()
	b := runtimeBundle(1502)
	b.Channels[0].Enabled = false
	trigger := config.ForwardTrigger{Mode: "periodic", IntervalMS: 50}
	b.ForwardTargets = []config.ForwardTarget{
		{ID: "web", Type: "http", Enabled: true, Trigger: trigger, Points: []string{"dev_meter.pt_low"}, HTTP: &config.HTTP{URL: endpoint.URL + "/?key=client-secret"}, Queue: config.ForwardQueue{RetryMinMS: 30, RetryMaxMS: 100}},
		{ID: "udp", Type: "udp_custom", Enabled: true, Trigger: config.ForwardTrigger{Mode: "on_change"}, Points: []string{"dev_meter.pt_low"}, UDPCustom: &config.CustomProtocol{Host: "127.0.0.1", Port: udp.LocalAddr().(*net.UDPAddr).Port, AckMode: "none"}},
	}
	rt, e := app.NewRuntime(t.Context(), b, nil, app.WithStorage(db))
	if e != nil {
		t.Fatal(e)
	}
	defer rt.Close()
	publish := func(value any) {
		rt.Bus.Publish(event.PointBatchEvent{Values: []point.PointValue{{DeviceID: "dev_meter", PointID: "pt_low", EngValue: value, Quality: point.QualityGood, SampledAt: time.Now()}}})
	}
	for i := 1; i <= 10; i++ {
		publish(i)
	}
	udp.SetReadDeadline(time.Now().Add(3 * time.Second))
	buf := make([]byte, 1400)
	n, _, e := udp.ReadFrom(buf)
	if e != nil || !bytes.Contains(buf[:n], []byte(`"value":10`)) {
		t.Fatal(e, string(buf[:n]))
	}
	poll := func(expected string) {
		deadline := time.Now().Add(3 * time.Second)
		for {
			data, _ := json.Marshal(rt.ForwardingStatus())
			s := string(data)
			if strings.Contains(s, "client-secret") || strings.Contains(s, "stay-private") || strings.Contains(s, "connected") {
				t.Fatal(s)
			}
			if strings.Contains(s, `"id":"web","state":"`+expected+`"`) && strings.Contains(s, `"id":"udp","state":"unknown","queue_depth":`) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal(s)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	poll("error")
	fail.Store(false)
	poll("unknown")
	publish(strings.Repeat("a", 1500))
	deadline := time.Now().Add(3 * time.Second)
	for {
		data, _ := json.Marshal(rt.ForwardingStatus())
		if bytes.Contains(data, []byte("UDP payload exceeds 1400 bytes")) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(string(data))
		}
		time.Sleep(10 * time.Millisecond)
	}
	publish(11)
	udp.SetReadDeadline(time.Now().Add(3 * time.Second))
	n, _, e = udp.ReadFrom(buf)
	if e != nil || !bytes.Contains(buf[:n], []byte(`"value":11`)) {
		t.Fatal(e, string(buf[:n]))
	}
	poll("unknown")
}
