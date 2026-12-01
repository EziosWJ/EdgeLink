package slave

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/control"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/transport"
)

func intPtr(value int) *int { return &value }

const testUnitID = 1

func testBundle() *config.Bundle {
	delay := func() []config.ControlStep {
		return []config.ControlStep{{ID: "step_delay", Type: "delay", DelayMS: 1}}
	}
	return &config.Bundle{
		SchemaVersion: 1,
		System: config.System{
			NodeID: "gw-test", HistoryRetentionDays: 7,
			HistoryMaxMB: 16, ForwardQueueMaxMB: 8, DiagRingCapacity: 100,
		},
		Channels: []config.Channel{{
			ID: "ch_test", Name: "test channel", Enabled: true, Mode: "tcp",
			Network: &config.Network{Host: "127.0.0.1", Port: 1502},
		}},
		Templates: []config.DeviceTemplate{{
			ID: "tpl_test", Version: "1.0.0", Name: "test template",
			Tasks: []config.Task{
				{ID: "task_regs", Name: "registers", Mode: "periodic", IntervalMS: 1000, FunctionCode: 3, StartAddress: 0, Quantity: 10, Enabled: true},
				{ID: "task_bits", Name: "bits", Mode: "periodic", IntervalMS: 1000, FunctionCode: 1, StartAddress: 0, Quantity: 10, Enabled: true},
			},
			Points: []config.Point{
				{ID: "pt_u32", Name: "u32", TaskID: "task_regs", Address: 0, DataType: "uint32", ByteOrder: "ABCD"},
				{ID: "pt_temp", Name: "temp", TaskID: "task_regs", Address: 2, DataType: "uint16", ByteOrder: "ABCD"},
				{ID: "pt_text", Name: "text", TaskID: "task_regs", Address: 4, DataType: "string", ByteLen: 4},
				{ID: "pt_flag", Name: "flag", TaskID: "task_bits", Address: 0, DataType: "bool"},
				{ID: "pt_flag2", Name: "flag2", TaskID: "task_bits", Address: 1, DataType: "bool"},
			},
			ControlTemplates: []config.ControlTemplate{
				{ID: "ctrl_u16", Name: "u16", Params: []config.ControlParam{{Name: "target", Type: "uint16", Required: true}}, Steps: delay()},
				{ID: "ctrl_u32", Name: "u32", Params: []config.ControlParam{{Name: "target32", Type: "uint32", Required: true}}, Steps: delay()},
				{ID: "ctrl_bool", Name: "bool", Params: []config.ControlParam{{Name: "on", Type: "bool", Required: true}}, Steps: delay()},
			},
		}},
		Devices: []config.DeviceInstance{{
			ID: "dev_test", Name: "test device", Enabled: true,
			ChannelID: "ch_test", SlaveID: 1, TemplateID: "tpl_test", TemplateVersion: "1.0.0",
		}},
		ModbusSlave: config.ModbusSlave{
			Enabled: true, ListenAddr: "127.0.0.1:0", UnitID: testUnitID,
			StatusBaseAddress: intPtr(9000),
			Mappings: []config.SlaveMapping{
				{ID: "map_ro32", RegisterType: "holding", Address: 0, DataType: "uint32", ByteOrder: "CDAB", Access: "ro", SourcePoint: "dev_test.pt_u32"},
				{ID: "map_ro16", RegisterType: "holding", Address: 10, DataType: "uint16", Access: "ro", SourcePoint: "dev_test.pt_temp"},
				{ID: "map_text", RegisterType: "holding", Address: 20, DataType: "string", ByteLen: 4, Access: "ro", SourcePoint: "dev_test.pt_text"},
				{ID: "map_coil", RegisterType: "coil", Address: 0, DataType: "bool", Access: "ro", SourcePoint: "dev_test.pt_flag"},
				{ID: "map_discrete", RegisterType: "discrete", Address: 2, DataType: "bool", Access: "ro", SourcePoint: "dev_test.pt_flag"},
				{ID: "map_wo16", RegisterType: "holding", Address: 100, DataType: "uint16", Access: "wo",
					ControlBinding: &config.ControlBinding{DeviceID: "dev_test", ControlTemplateID: "ctrl_u16", ParamName: "target", StatusRegister: intPtr(9100)}},
				{ID: "map_wo32", RegisterType: "holding", Address: 110, DataType: "uint32", ByteOrder: "CDAB", Access: "wo",
					ControlBinding: &config.ControlBinding{DeviceID: "dev_test", ControlTemplateID: "ctrl_u32", ParamName: "target32"}},
				{ID: "map_coil_wo", RegisterType: "coil", Address: 5, DataType: "bool", Access: "wo",
					ControlBinding: &config.ControlBinding{DeviceID: "dev_test", ControlTemplateID: "ctrl_bool", ParamName: "on"}},
			},
		},
	}
}

func seedStore(t *testing.T, store *point.Store) {
	t.Helper()
	registers := make([]byte, 20)
	binary.BigEndian.PutUint32(registers[0:4], 0x11223344)
	binary.BigEndian.PutUint16(registers[4:6], 1234) // address 2
	copy(registers[8:12], "AB")                      // addresses 4-5, byte_len 4
	store.ApplyTask("dev_test", "task_regs", modbus.TransactionResult{
		Response: modbus.Response{Function: modbus.FCReadHoldingRegisters, Data: registers},
	}, time.Now())

	bits := []byte{0b00000001, 0}
	store.ApplyTask("dev_test", "task_bits", modbus.TransactionResult{
		Response: modbus.Response{Function: modbus.FCReadCoils, Data: bits},
	}, time.Now())
}

type fakeEngine struct {
	mu      sync.Mutex
	status  control.Status
	execErr error
	next    int
	execs   map[string]control.Execution
	calls   []control.ExecuteRequest
}

func newFakeEngine() *fakeEngine {
	return &fakeEngine{status: control.StatusRunning, execs: make(map[string]control.Execution)}
}

func (f *fakeEngine) Execute(_ context.Context, req control.ExecuteRequest) (control.Execution, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, req)
	if f.execErr != nil {
		return control.Execution{}, f.execErr
	}
	f.next++
	execution := control.Execution{
		ExecID: fmt.Sprintf("exec-%d", f.next), Source: req.Source,
		DeviceID: req.DeviceID, ControlTemplateID: req.ControlTemplateID,
		Status: control.StatusAccepted,
	}
	f.execs[execution.ExecID] = execution
	return execution, nil
}

func (f *fakeEngine) Get(id string) (control.Execution, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	execution, found := f.execs[id]
	if found {
		execution.Status = f.status
	}
	return execution, found, nil
}

func (f *fakeEngine) setStatus(status control.Status) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.status = status
}

func (f *fakeEngine) setError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.execErr = err
}

func (f *fakeEngine) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeEngine) lastCall(t *testing.T) control.ExecuteRequest {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.calls) == 0 {
		t.Fatal("control engine was not called")
	}
	return f.calls[len(f.calls)-1]
}

func newTestStore(t *testing.T, bundle *config.Bundle) *point.Store {
	t.Helper()
	store, err := point.NewStore(bundle)
	if err != nil {
		t.Fatalf("new point store: %v", err)
	}
	seedStore(t, store)
	return store
}

func startTestServer(t *testing.T, engine ControlEngine) (*Server, string) {
	t.Helper()
	return startTestServerContext(t, engine, context.Background())
}

func startTestServerContext(t *testing.T, engine ControlEngine, ctx context.Context) (*Server, string) {
	t.Helper()
	bundle := testBundle()
	if issues := bundle.Validate(); len(issues) != 0 {
		t.Fatalf("test bundle is invalid: %+v", issues)
	}
	store := newTestStore(t, bundle)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server, err := NewServer(Options{Bundle: bundle, Store: store, Controls: engine, Logger: logger})
	if err != nil {
		t.Fatalf("new server: %v", err)
	}
	if err := server.Start(ctx); err != nil {
		t.Fatalf("start server: %v", err)
	}
	t.Cleanup(func() { _ = server.Close() })
	return server, server.Addr().String()
}

func dialClient(t *testing.T, address string) *modbus.Executor {
	t.Helper()
	conn := transport.NewTCP(address, transport.ModeTCP, time.Second)
	if err := conn.Open(context.Background()); err != nil {
		t.Fatalf("dial slave: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return modbus.NewExecutor(conn)
}

func roundTrip(t *testing.T, executor *modbus.Executor, req modbus.Request) modbus.Response {
	t.Helper()
	result := executor.Execute(context.Background(), req, time.Second)
	if result.Err != nil {
		t.Fatalf("modbus request 0x%02x: %v", req.Function, result.Err)
	}
	return result.Response
}

func request(fc modbus.FunctionCode, address, quantity uint16, data ...byte) modbus.Request {
	return modbus.Request{SlaveID: testUnitID, Function: fc, Address: address, Quantity: quantity, Data: data}
}

func expectException(t *testing.T, response modbus.Response, want uint8) {
	t.Helper()
	if response.ExceptionCode != want {
		t.Fatalf("exception code = 0x%02x, want 0x%02x", response.ExceptionCode, want)
	}
}

func readRegister(t *testing.T, executor *modbus.Executor, address uint16) uint16 {
	t.Helper()
	response := roundTrip(t, executor, request(modbus.FCReadHoldingRegisters, address, 1))
	if response.ExceptionCode != 0 {
		t.Fatalf("read register %d: exception 0x%02x", address, response.ExceptionCode)
	}
	if len(response.Data) != 2 {
		t.Fatalf("read register %d: data length %d, want 2", address, len(response.Data))
	}
	return binary.BigEndian.Uint16(response.Data)
}

func waitRegister(t *testing.T, executor *modbus.Executor, address uint16, want uint16, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		got := readRegister(t, executor, address)
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("status register %d = %d, want %d", address, got, want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestReadMappedRegisters(t *testing.T) {
	_, address := startTestServer(t, newFakeEngine())
	executor := dialClient(t, address)

	response := roundTrip(t, executor, request(modbus.FCReadHoldingRegisters, 0, 2))
	if response.ExceptionCode != 0 {
		t.Fatalf("read u32 exception 0x%02x", response.ExceptionCode)
	}
	if want := []byte{0x33, 0x44, 0x11, 0x22}; !bytes.Equal(response.Data, want) {
		t.Fatalf("CDAB uint32 read = %x, want %x", response.Data, want)
	}

	response = roundTrip(t, executor, request(modbus.FCReadHoldingRegisters, 10, 3))
	if want := []byte{0x04, 0xD2, 0x00, 0x00, 0x00, 0x00}; !bytes.Equal(response.Data, want) {
		t.Fatalf("uint16 plus unmapped read = %x, want %x", response.Data, want)
	}

	response = roundTrip(t, executor, request(modbus.FCReadHoldingRegisters, 20, 2))
	if want := []byte{'A', 'B', 0, 0}; !bytes.Equal(response.Data, want) {
		t.Fatalf("string read = %x, want %x", response.Data, want)
	}

	response = roundTrip(t, executor, request(modbus.FCReadHoldingRegisters, 9000, 2))
	if want := []byte{0, 0, 0, 0}; !bytes.Equal(response.Data, want) {
		t.Fatalf("idle status registers = %x, want zeros", response.Data)
	}

	response = roundTrip(t, executor, request(modbus.FCReadInputRegisters, 0, 2))
	if want := []byte{0, 0, 0, 0}; !bytes.Equal(response.Data, want) {
		t.Fatalf("unmapped input registers = %x, want zeros", response.Data)
	}

	response = roundTrip(t, executor, request(modbus.FCReadCoils, 0, 8))
	if want := []byte{0x01}; !bytes.Equal(response.Data, want) {
		t.Fatalf("coil read = %x, want %x", response.Data, want)
	}

	response = roundTrip(t, executor, request(modbus.FCReadDiscreteInputs, 2, 1))
	if want := []byte{0x01}; !bytes.Equal(response.Data, want) {
		t.Fatalf("discrete input read = %x, want %x", response.Data, want)
	}
}

func TestReadQuantityLimits(t *testing.T) {
	_, address := startTestServer(t, newFakeEngine())

	// The client codec enforces the same limits, so send the frames raw.
	pdu := rawExchange(t, address, testUnitID, []byte{0x03, 0x00, 0x00, 0x00, 126})
	if want := []byte{0x83, exceptionIllegalDataValue}; !bytes.Equal(pdu, want) {
		t.Fatalf("126-register read = %x, want %x", pdu, want)
	}
	pdu = rawExchange(t, address, testUnitID, []byte{0x01, 0x00, 0x00, 0x07, 0xD1})
	if want := []byte{0x81, exceptionIllegalDataValue}; !bytes.Equal(pdu, want) {
		t.Fatalf("2001-coil read = %x, want %x", pdu, want)
	}
}

func TestReadPointQualityRegister(t *testing.T) {
	bundle := testBundle()
	bundle.ModbusSlave.Mappings[0].QualityRegister = intPtr(9200)
	if issues := bundle.Validate(); len(issues) != 0 {
		t.Fatalf("quality map rejected: %+v", issues)
	}
	store := newTestStore(t, bundle)
	server, err := NewServer(Options{Bundle: bundle, Store: store, Controls: newFakeEngine()})
	if err != nil {
		t.Fatal(err)
	}
	pdu := []byte{byte(modbus.FCReadInputRegisters), 0x23, 0xf0, 0, 1}
	readQuality := func(want uint16) {
		t.Helper()
		got := server.handlePDU(pdu)
		if len(got) != 4 || binary.BigEndian.Uint16(got[2:]) != want {
			t.Fatalf("quality response = %x, want %d", got, want)
		}
	}
	readQuality(0)
	store.MarkCommunicationLoss("ch_test", "dev_test")
	readQuality(2)
}

func TestWriteRejections(t *testing.T) {
	engine := newFakeEngine()
	_, address := startTestServer(t, engine)
	executor := dialClient(t, address)

	cases := []struct {
		name string
		req  modbus.Request
	}{
		{"read-only holding mapping", request(modbus.FCWriteSingleRegister, 0, 1, 0x00, 0x01)},
		{"unmapped holding address", request(modbus.FCWriteSingleRegister, 500, 1, 0x00, 0x01)},
		{"data outside mapping", request(modbus.FCWriteMultipleRegisters, 100, 2, 0x00, 0x01, 0x00, 0x02)},
		{"partial mapping", request(modbus.FCWriteMultipleRegisters, 99, 2, 0x00, 0x01, 0x00, 0x02)},
		{"explicit status register", request(modbus.FCWriteSingleRegister, 9100, 1, 0x00, 0x01)},
		{"implicit status register", request(modbus.FCWriteSingleRegister, 9000, 1, 0x00, 0x01)},
		{"read-only coil", request(modbus.FCWriteSingleCoil, 0, 1, 0xFF, 0x00)},
		{"unmapped coil", request(modbus.FCWriteSingleCoil, 9, 1, 0xFF, 0x00)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			expectException(t, roundTrip(t, executor, tc.req), exceptionIllegalDataAddress)
		})
	}
	if calls := engine.callCount(); calls != 0 {
		t.Fatalf("control engine calls = %d, want 0", calls)
	}
}

func TestWriteControlErrorMapping(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want uint8
	}{
		{"invalid control", control.ErrInvalidControl, exceptionIllegalDataValue},
		{"wrapped precondition", fmt.Errorf("%w: voltage too high", control.ErrPrecondition), exceptionIllegalDataValue},
		{"busy", control.ErrControlBusy, exceptionSlaveBusy},
		{"device unavailable", control.ErrDeviceUnavailable, exceptionGatewayTarget},
		{"storage unavailable", control.ErrStorageUnavailable, exceptionSlaveFailure},
		{"other", errors.New("unexpected failure"), exceptionSlaveFailure},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			engine := newFakeEngine()
			engine.setError(tc.err)
			_, address := startTestServer(t, engine)
			executor := dialClient(t, address)

			response := roundTrip(t, executor, request(modbus.FCWriteSingleRegister, 100, 1, 0x00, 0x05))
			expectException(t, response, tc.want)
			if got := readRegister(t, executor, 9100); got != statusIdle {
				t.Fatalf("status register = %d, want idle", got)
			}
		})
	}
}

func TestWriteAcceptedStatusLifecycle(t *testing.T) {
	cases := []struct {
		name  string
		final control.Status
		want  uint16
	}{
		{"succeeded", control.StatusSucceeded, statusSucceeded},
		{"failed", control.StatusFailed, statusFailed},
		{"rejected", control.StatusRejected, statusFailed},
		{"unknown timeout", control.StatusUnknownTimeout, statusUnknownTimeout},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			engine := newFakeEngine()
			_, address := startTestServer(t, engine)
			executor := dialClient(t, address)

			response := roundTrip(t, executor, request(modbus.FCWriteSingleRegister, 100, 1, 0x00, 0x05))
			if response.ExceptionCode != 0 {
				t.Fatalf("write exception 0x%02x", response.ExceptionCode)
			}
			if want := []byte{0x00, 0x64, 0x00, 0x05}; !bytes.Equal(response.Data, want) {
				t.Fatalf("write echo = %x, want %x", response.Data, want)
			}
			if got := readRegister(t, executor, 9100); got != statusAccepted {
				t.Fatalf("status register after acceptance = %d, want 1", got)
			}

			call := engine.lastCall(t)
			if call.Source != "modbus_slave" || call.DeviceID != "dev_test" || call.ControlTemplateID != "ctrl_u16" {
				t.Fatalf("unexpected control request: %+v", call)
			}
			if call.IdempotencyKey != "" {
				t.Fatalf("idempotency key = %q, want empty", call.IdempotencyKey)
			}
			if got, ok := call.Params["target"].(uint16); !ok || got != 5 {
				t.Fatalf("target param = %#v, want uint16(5)", call.Params["target"])
			}

			engine.setStatus(tc.final)
			waitRegister(t, executor, 9100, tc.want, 2*time.Second)
		})
	}
}

func TestWriteUint32AndCoils(t *testing.T) {
	engine := newFakeEngine()
	_, address := startTestServer(t, engine)
	executor := dialClient(t, address)

	// CDAB uint32 multi-register write decodes to the canonical value.
	response := roundTrip(t, executor, request(modbus.FCWriteMultipleRegisters, 110, 2, 0x33, 0x44, 0x11, 0x22))
	if response.ExceptionCode != 0 {
		t.Fatalf("uint32 write exception 0x%02x", response.ExceptionCode)
	}
	call := engine.lastCall(t)
	if got, ok := call.Params["target32"].(uint32); !ok || got != 0x11223344 {
		t.Fatalf("target32 param = %#v, want uint32(0x11223344)", call.Params["target32"])
	}
	if got := readRegister(t, executor, 9000); got != statusAccepted {
		t.Fatalf("implicit status register 9000 = %d, want 1", got)
	}

	response = roundTrip(t, executor, request(modbus.FCWriteSingleCoil, 5, 1, 0xFF, 0x00))
	if response.ExceptionCode != 0 {
		t.Fatalf("single coil write exception 0x%02x", response.ExceptionCode)
	}
	call = engine.lastCall(t)
	if got, ok := call.Params["on"].(bool); !ok || !got {
		t.Fatalf("on param = %#v, want true", call.Params["on"])
	}
	if got := readRegister(t, executor, 9001); got != statusAccepted {
		t.Fatalf("implicit status register 9001 = %d, want 1", got)
	}

	response = roundTrip(t, executor, request(modbus.FCWriteMultipleCoils, 5, 1, 0x00))
	if response.ExceptionCode != 0 {
		t.Fatalf("multiple coil write exception 0x%02x", response.ExceptionCode)
	}
	call = engine.lastCall(t)
	if got, ok := call.Params["on"].(bool); !ok || got {
		t.Fatalf("on param = %#v, want false", call.Params["on"])
	}

	// Status words are readable through both register spaces.
	response = roundTrip(t, executor, request(modbus.FCReadInputRegisters, 9000, 2))
	if want := []byte{0x00, 0x01, 0x00, 0x01}; !bytes.Equal(response.Data, want) {
		t.Fatalf("status via FC04 = %x, want %x", response.Data, want)
	}
}

func TestUnsupportedFunctionCode(t *testing.T) {
	_, address := startTestServer(t, newFakeEngine())

	// The client codec rejects unsupported function codes, so send the frame raw.
	pdu := rawExchange(t, address, testUnitID, []byte{0x07, 0x00, 0x00, 0x00, 0x01})
	if want := []byte{0x87, exceptionIllegalFunction}; !bytes.Equal(pdu, want) {
		t.Fatalf("unsupported function response = %x, want %x", pdu, want)
	}
}

func rawExchange(t *testing.T, address string, unit uint8, pdu []byte) []byte {
	t.Helper()
	conn, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	frame := []byte{0x00, 0x01, 0x00, 0x00, byte((1 + len(pdu)) >> 8), byte(1 + len(pdu)), unit}
	frame = append(frame, pdu...)
	if _, err := conn.Write(frame); err != nil {
		t.Fatal(err)
	}
	var header [6]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		t.Fatalf("read response header: %v", err)
	}
	length := int(binary.BigEndian.Uint16(header[4:6]))
	body := make([]byte, length)
	if _, err := io.ReadFull(conn, body); err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return body[1:]
}

func TestUnknownUnitIsIgnored(t *testing.T) {
	_, address := startTestServer(t, newFakeEngine())
	executor := dialClient(t, address)

	ignored := modbus.Request{SlaveID: testUnitID + 1, Function: modbus.FCReadHoldingRegisters, Address: 0, Quantity: 1}
	if result := executor.Execute(context.Background(), ignored, 150*time.Millisecond); result.Err == nil {
		t.Fatal("request to another unit unexpectedly received a response")
	}

	response := roundTrip(t, executor, request(modbus.FCReadHoldingRegisters, 10, 1))
	if want := []byte{0x04, 0xD2}; !bytes.Equal(response.Data, want) {
		t.Fatalf("read after ignored unit = %x, want %x", response.Data, want)
	}
}

func TestMalformedFramingClosesConnection(t *testing.T) {
	_, address := startTestServer(t, newFakeEngine())
	conn, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	// Protocol ID must be zero.
	if _, err := conn.Write([]byte{0x00, 0x01, 0x00, 0x01, 0x00, 0x02, testUnitID}); err != nil {
		t.Fatal(err)
	}
	var one [1]byte
	if n, err := conn.Read(one[:]); err == nil || n != 0 {
		t.Fatalf("read after malformed frame = %d, %v; want connection closed", n, err)
	}
}

func TestCloseStopsServerAndClients(t *testing.T) {
	server, address := startTestServer(t, newFakeEngine())
	executor := dialClient(t, address)
	_ = roundTrip(t, executor, request(modbus.FCReadHoldingRegisters, 10, 1))

	if err := server.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := server.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if err := server.Start(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("start after close = %v, want ErrClosed", err)
	}
	if conn, err := net.DialTimeout("tcp", address, 200*time.Millisecond); err == nil {
		conn.Close()
		t.Fatal("dial after close succeeded")
	}
	result := executor.Execute(context.Background(), request(modbus.FCReadHoldingRegisters, 10, 1), 500*time.Millisecond)
	if result.Err == nil {
		t.Fatal("request on a closed server unexpectedly succeeded")
	}
}

func TestContextCancellationClosesServer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_, address := startTestServerContext(t, newFakeEngine(), ctx)
	executor := dialClient(t, address)
	_ = roundTrip(t, executor, request(modbus.FCReadHoldingRegisters, 10, 1))

	cancel()
	deadline := time.Now().Add(2 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", address, 100*time.Millisecond)
		if err != nil {
			break
		}
		conn.Close()
		if time.Now().After(deadline) {
			t.Fatal("server kept accepting connections after context cancellation")
		}
		time.Sleep(10 * time.Millisecond)
	}
	result := executor.Execute(context.Background(), request(modbus.FCReadHoldingRegisters, 10, 1), 500*time.Millisecond)
	if result.Err == nil {
		t.Fatal("request on a canceled server unexpectedly succeeded")
	}
}

func TestConcurrentClients(t *testing.T) {
	_, address := startTestServer(t, newFakeEngine())

	const clients = 4
	const iterations = 25
	executors := make([]*modbus.Executor, clients)
	for i := range executors {
		executors[i] = dialClient(t, address)
	}
	var wg sync.WaitGroup
	errs := make(chan error, clients)
	for i := 0; i < clients; i++ {
		wg.Add(1)
		go func(executor *modbus.Executor) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				result := executor.Execute(context.Background(), request(modbus.FCReadHoldingRegisters, 10, 1), time.Second)
				if result.Err != nil {
					errs <- result.Err
					return
				}
				if result.Response.ExceptionCode != 0 {
					errs <- fmt.Errorf("exception 0x%02x", result.Response.ExceptionCode)
					return
				}
				if !bytes.Equal(result.Response.Data, []byte{0x04, 0xD2}) {
					errs <- fmt.Errorf("data = %x, want 04d2", result.Response.Data)
					return
				}
			}
		}(executors[i])
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestImplicitStatusAllocation(t *testing.T) {
	bundle := testBundle()
	bundle.ModbusSlave.StatusBaseAddress = intPtr(110)
	store := newTestStore(t, bundle)
	mapped, err := newMapper(bundle, store)
	if err != nil {
		t.Fatalf("new mapper: %v", err)
	}
	// Address 110 is occupied by map_wo32, so implicit allocation skips it.
	if mapped.statusAt[112] == nil {
		t.Fatalf("implicit status for map_wo32 missing at 112; got %v", statusAddresses(mapped))
	}
	if mapped.statusAt[113] == nil {
		t.Fatalf("implicit status for map_coil_wo missing at 113; got %v", statusAddresses(mapped))
	}
	if mapped.statusAt[9100] == nil {
		t.Fatal("explicit status register 9100 missing")
	}
	if mapped.statusAt[110] != nil || mapped.statusAt[111] != nil {
		t.Fatalf("implicit status allocated inside a mapping interval: %v", statusAddresses(mapped))
	}
}

func statusAddresses(mapped *mapper) []uint16 {
	addresses := make([]uint16, 0, len(mapped.statusAt))
	for address := range mapped.statusAt {
		addresses = append(addresses, address)
	}
	return addresses
}

func TestByteOrderRoundTrip(t *testing.T) {
	cases := []struct {
		order string
		want  []byte
	}{
		{"ABCD", []byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88}},
		{"BADC", []byte{0x22, 0x11, 0x44, 0x33, 0x66, 0x55, 0x88, 0x77}},
		{"CDAB", []byte{0x77, 0x88, 0x55, 0x66, 0x33, 0x44, 0x11, 0x22}},
		{"DCBA", []byte{0x88, 0x77, 0x66, 0x55, 0x44, 0x33, 0x22, 0x11}},
	}
	canonical := []byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88}
	for _, tc := range cases {
		t.Run(tc.order, func(t *testing.T) {
			wire := applyByteOrder(canonical, tc.order)
			if !bytes.Equal(wire, tc.want) {
				t.Fatalf("%s = %x, want %x", tc.order, wire, tc.want)
			}
			if back := applyByteOrder(wire, tc.order); !bytes.Equal(back, canonical) {
				t.Fatalf("%s round trip = %x, want %x", tc.order, back, canonical)
			}
		})
	}
}

func TestEncodeEngValue(t *testing.T) {
	tests := []struct {
		name     string
		dataType string
		byteLen  int
		scale    float64
		offset   float64
		value    any
		want     []byte
	}{
		{"uint32", "uint32", 0, 1, 0, uint32(0x11223344), []byte{0x11, 0x22, 0x33, 0x44}},
		{"uint16 scaled", "uint16", 0, 0.1, 0, 500, []byte{0x00, 0x32}},
		{"uint16 offset", "uint16", 0, 1, -5, 10, []byte{0x00, 0x05}},
		{"bool true", "bool", 0, 1, 0, true, []byte{0x00, 0x01}},
		{"bool false", "bool", 0, 1, 0, false, []byte{0x00, 0x00}},
		{"string padded", "string", 4, 1, 0, "AB", []byte{'A', 'B', 0, 0}},
		{"int16 negative", "int16", 0, 1, 0, int16(-2), []byte{0xFF, 0xFE}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := encodeEngValue(tc.dataType, tc.byteLen, tc.scale, tc.offset, tc.value)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			if !bytes.Equal(got, tc.want) {
				t.Fatalf("encode = %x, want %x", got, tc.want)
			}
		})
	}
}

func TestScaleParam(t *testing.T) {
	entry := &mappingEntry{dataType: "uint16", scale: 0.1}
	param, err := scaleParam(entry, uint16(50))
	if err != nil {
		t.Fatalf("scale: %v", err)
	}
	if got, ok := param.(uint64); !ok || got != 500 {
		t.Fatalf("scaled param = %#v, want uint64(500)", param)
	}

	entry.scale = 0
	if _, err := scaleParam(entry, uint16(1)); err == nil {
		t.Fatal("zero scale unexpectedly accepted")
	}
}

func TestNewServerValidation(t *testing.T) {
	bundle := testBundle()
	store := newTestStore(t, bundle)

	disabled := *bundle
	disabled.ModbusSlave.Enabled = false
	if _, err := NewServer(Options{Bundle: &disabled, Store: store, Controls: newFakeEngine()}); err == nil {
		t.Fatal("disabled slave unexpectedly accepted")
	}

	badUnit := *bundle
	badUnit.ModbusSlave.UnitID = 0
	if _, err := NewServer(Options{Bundle: &badUnit, Store: store, Controls: newFakeEngine()}); err == nil {
		t.Fatal("invalid unit ID unexpectedly accepted")
	}

	overlap := *bundle
	overlap.ModbusSlave.Mappings = append([]config.SlaveMapping(nil), bundle.ModbusSlave.Mappings...)
	overlap.ModbusSlave.Mappings[1].Address = 1
	if _, err := NewServer(Options{Bundle: &overlap, Store: store, Controls: newFakeEngine()}); err == nil {
		t.Fatal("overlapping mappings unexpectedly accepted")
	}

	readOnlyBinding := *bundle
	readOnlyBinding.ModbusSlave.Mappings = append([]config.SlaveMapping(nil), bundle.ModbusSlave.Mappings...)
	readOnlyBinding.ModbusSlave.Mappings[0].ControlBinding = &config.ControlBinding{
		DeviceID: "dev_test", ControlTemplateID: "ctrl_u16", ParamName: "target",
	}
	if _, err := NewServer(Options{Bundle: &readOnlyBinding, Store: store, Controls: newFakeEngine()}); err == nil {
		t.Fatal("control binding on a read-only mapping unexpectedly accepted")
	}

	if _, err := NewServer(Options{Bundle: bundle, Store: nil, Controls: newFakeEngine()}); err == nil {
		t.Fatal("nil point store unexpectedly accepted")
	}
	if _, err := NewServer(Options{Bundle: bundle, Store: store, Controls: nil}); err == nil {
		t.Fatal("nil control engine unexpectedly accepted")
	}
}
