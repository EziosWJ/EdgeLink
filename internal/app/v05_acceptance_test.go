package app_test

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/api"
	"github.com/EziosWJ/EdgeLink/internal/app"
	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/storage"
	"github.com/EziosWJ/EdgeLink/internal/transport"
)

func v05Bundle(port int) *config.Bundle {
	bundle := runtimeBundle(port)
	bundle.System.DiagRingCapacity = 100
	bundle.Templates[0].Tasks[0].Mode = "periodic"
	bundle.Templates[0].Tasks[0].IntervalMS = 20
	bundle.Templates[0].Tasks[0].Enabled = true
	bundle.Templates[0].Tasks[0].Quantity = 1
	return bundle
}

func TestV05ManualTXReadsWritesAndAudits(t *testing.T) {
	var writes atomic.Int32
	port, wire := v03Slave(t, func(request []byte) []byte {
		if request[7] == byte(modbus.FCReadHoldingRegisters) {
			return v03ReadReply(request, 0x1234)
		}
		writes.Add(1)
		return slices.Clone(request)
	})
	dir := t.TempDir()
	persistence, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer persistence.Close()
	rt, err := app.NewRuntime(t.Context(), v05Bundle(port), nil, app.WithStorage(persistence))
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	read, err := rt.ManualTX(t.Context(), api.ManualTXRequest{
		ChannelID: "ch_tcp", DeviceID: "dev_meter", SlaveID: 1,
		FunctionCode: 3, Address: 0, Quantity: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if read.DataHex != "1234" || read.ExceptionCode != 0 || read.RawTXHex == "" {
		t.Fatalf("manual read = %+v", read)
	}

	written, err := rt.ManualTX(t.Context(), api.ManualTXRequest{
		ChannelID: "ch_tcp", DeviceID: "dev_meter", SlaveID: 1,
		FunctionCode: 6, Address: 0, Quantity: 1, DataHex: "4321",
	})
	if err != nil {
		t.Fatal(err)
	}
	if written.ExceptionCode != 0 || written.DataHex != "00004321" || writes.Load() != 1 {
		t.Fatalf("manual write = %+v, writes=%d", written, writes.Load())
	}
	if _, err := rt.ManualTX(t.Context(), api.ManualTXRequest{
		ChannelID: "ch_tcp", SlaveID: 0, FunctionCode: 3, Address: 0, Quantity: 1,
	}); !errors.Is(err, api.ErrManualInvalid) {
		t.Fatalf("broadcast slave ID = %v", err)
	}
	if _, err := rt.ManualTX(t.Context(), api.ManualTXRequest{
		ChannelID: "ch_tcp", SlaveID: 1, FunctionCode: 7, Address: 0, Quantity: 1,
	}); !errors.Is(err, api.ErrManualInvalid) {
		t.Fatalf("unsupported function = %v", err)
	}

	page, err := persistence.QueryFaults(t.Context(), storage.FaultQuery{EntityType: "manual_tx", Limit: 100})
	if err != nil {
		t.Fatal(err)
	}
	var requested, completed bool
	for _, fault := range page.Items {
		requested = requested || bytes.Contains([]byte(fault.Message), []byte(`"result":"requested"`))
		completed = completed || bytes.Contains([]byte(fault.Message), []byte(`"result":"completed"`))
	}
	if !requested || !completed {
		t.Fatalf("manual write audit missing: %+v", page.Items)
	}
	// The read transaction is not audited.
	if len(page.Items) != 2 {
		t.Fatalf("unexpected manual TX audit rows: %+v", page.Items)
	}
	select {
	case exchange := <-wire:
		if exchange.request == "" {
			t.Fatal("empty wire capture")
		}
	default:
	}
}

func TestV05ManualWriteNeverRetries(t *testing.T) {
	var writes atomic.Int32
	port, _ := v03Slave(t, func(request []byte) []byte {
		if request[7] == byte(modbus.FCWriteSingleRegister) {
			writes.Add(1)
			return nil // withhold the write acknowledgment
		}
		return v03ReadReply(request, 1)
	})
	bundle := v05Bundle(port)
	timeout := 100
	bundle.Channels[0].Timing.ReadTimeoutMS = timeout
	persistence, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer persistence.Close()
	rt, err := app.NewRuntime(t.Context(), bundle, nil, app.WithStorage(persistence))
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	_, err = rt.ManualTX(t.Context(), api.ManualTXRequest{
		ChannelID: "ch_tcp", DeviceID: "dev_meter", SlaveID: 1,
		FunctionCode: 6, Address: 0, Quantity: 1, DataHex: "0001",
	})
	if err == nil {
		t.Fatal("manual write with a withheld ACK succeeded")
	}
	time.Sleep(150 * time.Millisecond)
	if writes.Load() != 1 {
		t.Fatalf("manual write was retried: %d wire writes", writes.Load())
	}
}

func TestManualWriteRequiresPersistentAudit(t *testing.T) {
	var writes atomic.Int32
	port, _ := v03Slave(t, func(request []byte) []byte {
		if request[7] == byte(modbus.FCWriteSingleRegister) {
			writes.Add(1)
			return slices.Clone(request)
		}
		return v03ReadReply(request, 1)
	})
	rt, err := app.NewRuntime(t.Context(), v05Bundle(port), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	_, err = rt.ManualTX(t.Context(), api.ManualTXRequest{
		ChannelID: "ch_tcp", SlaveID: 1, FunctionCode: 6, Quantity: 1, DataHex: "0001",
	})
	if !errors.Is(err, api.ErrManualUnavailable) || writes.Load() != 0 {
		t.Fatalf("manual write without audit returned %v and sent %d writes", err, writes.Load())
	}
}

func TestV05ModbusSlaveServesStoreAndMapsWritesToControl(t *testing.T) {
	port, _ := v03Slave(t, func(request []byte) []byte {
		if request[7] == byte(modbus.FCReadHoldingRegisters) {
			return v03ReadReply(request, 0x000b)
		}
		return slices.Clone(request)
	})
	bundle := v05Bundle(port)
	writeAddress := 10
	bundle.Templates[0].ControlTemplates = []config.ControlTemplate{{
		ID: "ctrl_set", Params: []config.ControlParam{{Name: "value", Type: "uint16", Required: true}},
		Steps: []config.ControlStep{{
			ID: "write", Type: "modbus_write", FunctionCode: 6,
			Address: &writeAddress, ValueExpr: "params.value",
		}},
	}}
	status := 9000
	bundle.ModbusSlave = config.ModbusSlave{
		Enabled: true, ListenAddr: "127.0.0.1:0", UnitID: 1,
		Mappings: []config.SlaveMapping{
			{ID: "map_read", RegisterType: "holding", Address: 0, DataType: "uint16",
				Access: "ro", SourcePoint: "dev_meter.pt_low"},
			{ID: "map_write", RegisterType: "holding", Address: 100, DataType: "uint16",
				Access: "wo", ControlBinding: &config.ControlBinding{
					DeviceID: "dev_meter", ControlTemplateID: "ctrl_set",
					ParamName: "value", StatusRegister: &status,
				}},
		},
	}
	rt, err := app.NewRuntime(t.Context(), bundle, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	deadline := time.Now().Add(3 * time.Second)
	for {
		if value, ok := rt.Store.Get("dev_meter", "pt_low"); ok && value.Quality == point.QualityGood {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("upstream point never became good")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if rt.Slave == nil || rt.Slave.Addr() == nil {
		t.Fatal("modbus slave did not start")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn := transport.NewTCP(rt.Slave.Addr().String(), transport.ModeTCP, time.Second)
	if err := conn.Open(ctx); err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := modbus.NewExecutor(conn)

	read := client.Execute(ctx, modbus.Request{
		SlaveID: 1, Function: modbus.FCReadHoldingRegisters, Quantity: 1,
	}, 2*time.Second)
	if read.Err != nil || !bytes.Equal(read.Response.Data, []byte{0x00, 0x0b}) {
		t.Fatalf("slave read = %+v", read)
	}
	illegal := client.Execute(ctx, modbus.Request{
		SlaveID: 1, Function: modbus.FCWriteSingleRegister, Address: 0, Quantity: 1,
		Data: []byte{0x00, 0x01},
	}, 2*time.Second)
	if illegal.Err != nil || illegal.Response.ExceptionCode != 0x02 {
		t.Fatalf("read-only slave write = %+v", illegal)
	}
	accepted := client.Execute(ctx, modbus.Request{
		SlaveID: 1, Function: modbus.FCWriteSingleRegister, Address: 100, Quantity: 1,
		Data: []byte{0x00, 0x05},
	}, 2*time.Second)
	if accepted.Err != nil || accepted.Response.ExceptionCode != 0 ||
		hex.EncodeToString(accepted.Response.Data) != "00640005" {
		t.Fatalf("bound slave write = %+v", accepted)
	}
	for {
		statusRead := client.Execute(ctx, modbus.Request{
			SlaveID: 1, Function: modbus.FCReadHoldingRegisters, Address: uint16(status), Quantity: 1,
		}, 2*time.Second)
		if statusRead.Err != nil || len(statusRead.Response.Data) != 2 {
			t.Fatalf("status read = %+v", statusRead)
		}
		switch code := be16(statusRead.Response.Data); code {
		case 2:
			return
		case 1, 0:
			// accepted/running or a not-yet-updated tracker: keep polling
		default:
			t.Fatalf("control finished with status register %d", code)
		}
		if time.Now().After(deadline) {
			t.Fatal("control status register never reached succeeded")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func be16(data []byte) uint16 {
	return uint16(data[0])<<8 | uint16(data[1])
}
