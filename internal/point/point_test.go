package point_test

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/point"
)

func TestDecodeNumericTypesAndByteOrders(t *testing.T) {
	cases := []struct {
		dataType string
		wire     []byte
		want     any
	}{
		{"int16", []byte{0xfe, 0xdc}, int16(-292)},
		{"uint16", []byte{0xfe, 0xdc}, uint16(0xfedc)},
		{"int32", []byte{0x89, 0xab, 0xcd, 0xef}, int32(-1985229329)},
		{"uint32", []byte{0x89, 0xab, 0xcd, 0xef}, uint32(0x89abcdef)},
		{"int64", []byte{0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32, 0x11}, int64(-81985529216486895)},
		{"uint64", []byte{0xfe, 0xdc, 0xba, 0x98, 0x76, 0x54, 0x32, 0x11}, uint64(0xfedcba9876543211)},
		{"float32", []byte{0xc1, 0x23, 0x45, 0x67}, float32(-10.20444393157959)},
		{"float64", []byte{0x40, 0x25, 0x13, 0x27, 0x48, 0x69, 0xab, 0xcd}, float64(10.537409079455665)},
	}
	orders := []struct {
		name, bytes16, bytes32, bytes64 string
	}{
		{"ABCD", "AB", "ABCD", "ABCDEFGH"},
		{"CDAB", "AB", "CDAB", "GHEFCDAB"},
		{"BADC", "BA", "BADC", "BADCFEHG"},
		{"DCBA", "BA", "DCBA", "HGFEDCBA"},
	}
	for _, tc := range cases {
		for _, order := range orders {
			t.Run(tc.dataType+"/"+order.name, func(t *testing.T) {
				layout := map[int]string{2: order.bytes16, 4: order.bytes32, 8: order.bytes64}[len(tc.wire)]
				payload := []byte{0xaa, 0xbb}
				for _, b := range layout {
					payload = append(payload, tc.wire[b-'A'])
				}
				task := config.Task{FunctionCode: 3, StartAddress: 100, Quantity: len(payload) / 2}
				assertDecode(t, config.Point{DataType: tc.dataType, Address: 101, ByteOrder: order.name}, task, payload, tc.want, tc.want)
			})
		}
	}
}

func TestDecodeBitsStringsAndFormula(t *testing.T) {
	bit := 15
	scale := 0.5
	cases := []struct {
		name     string
		point    config.Point
		task     config.Task
		payload  []byte
		raw, eng any
	}{
		{"coil crosses byte", config.Point{DataType: "bool", Address: 29}, config.Task{FunctionCode: 1, StartAddress: 20, Quantity: 10}, []byte{0xff, 2}, true, true},
		{"discrete input false", config.Point{DataType: "bool", Address: 28}, config.Task{FunctionCode: 2, StartAddress: 20, Quantity: 10}, []byte{0xff, 2}, false, false},
		{"register bit 15", config.Point{DataType: "bool", BitOffset: &bit}, config.Task{FunctionCode: 4, Quantity: 1}, []byte{0x80, 0}, true, true},
		{"default register bit", config.Point{DataType: "bool"}, config.Task{FunctionCode: 3, Quantity: 1}, []byte{0x80, 0}, false, false},
		{"trim string padding", config.Point{DataType: "string", ByteLen: 5}, config.Task{FunctionCode: 4, Quantity: 3}, []byte{'A', 0xc3, 0xa9, ' ', 0, '!'}, "Aé", "Aé"},
		{"swapped odd string", config.Point{DataType: "string", ByteLen: 3, StringSwapBytes: true}, config.Task{FunctionCode: 3, Quantity: 2}, []byte{'B', 'A', '!', 'C'}, "ABC", "ABC"},
		{"scale then formula", config.Point{DataType: "int16", Scale: &scale, Offset: 1, Formula: "clamp(round(abs(x) / 2 + min(2, max(1, 3))), 0, 9)"}, config.Task{FunctionCode: 3, Quantity: 1}, []byte{0xff, 0xed}, int16(-19), float64(6)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assertDecode(t, tc.point, tc.task, tc.payload, tc.raw, tc.eng)
		})
	}
	for _, formula := range []string{"x / 0", "unknown(x)", "x +", "missing + x"} {
		t.Run(formula, func(t *testing.T) {
			raw, _, err := point.Decode(config.Point{DataType: "uint16", Formula: formula}, config.Task{FunctionCode: 3, Quantity: 1}, []byte{0, 1})
			if raw != uint16(1) || err == nil {
				t.Fatalf("raw = %v, error = %v; want raw 1 and an error", raw, err)
			}
		})
	}
}

func assertDecode(t *testing.T, p config.Point, task config.Task, payload []byte, wantRaw, wantEng any) {
	t.Helper()
	raw, eng, err := point.Decode(p, task, payload)
	if err != nil || raw != wantRaw || eng != wantEng {
		t.Fatalf("Decode = (%T(%v), %T(%v), %v), want (%T(%v), %T(%v), nil)", raw, raw, eng, eng, err, wantRaw, wantRaw, wantEng, wantEng)
	}
}

func TestStoreExactBoundsPreserveLastGood(t *testing.T) {
	const limit uint64 = 9007199254740993
	store := newPointStore(t, []config.Task{{ID: "task_read", FunctionCode: 3, Quantity: 4}}, []config.Point{{
		ID: "pt_counter", TaskID: "task_read", DataType: "uint64", MaxValid: json.RawMessage("9007199254740993"),
	}}, nil)
	at := time.Unix(100, 0)
	data := make([]byte, 8)
	binary.BigEndian.PutUint64(data, limit)
	good := store.ApplyTask("dev_meter", "task_read", holdingResult(data), at)[0]
	if good.Quality != point.QualityGood || good.EngValue != limit || good.LastGoodValue != limit || !good.LastGoodAt.Equal(at) {
		t.Fatalf("valid upper bound: %+v", good)
	}
	binary.BigEndian.PutUint64(data, limit+1)
	invalid := store.ApplyTask("dev_meter", "task_read", holdingResult(data), at.Add(time.Second))[0]
	if invalid.Quality != point.QualityInvalid || invalid.RawValue != limit+1 || invalid.EngValue != limit+1 ||
		invalid.LastGoodValue != limit || !invalid.LastGoodAt.Equal(at) || invalid.Revision <= good.Revision {
		t.Fatalf("one over exact upper bound: %+v", invalid)
	}
}

func TestStoreAtomicTaskSnapshot(t *testing.T) {
	store := newPointStore(t, []config.Task{{ID: "task_read", FunctionCode: 3, Quantity: 2}}, []config.Point{
		{ID: "pt_first", TaskID: "task_read", DataType: "uint16"},
		{ID: "pt_second", TaskID: "task_read", Address: 1, DataType: "uint16"},
	}, []config.VirtualPoint{{
		ID: "pt_sum", DataType: "uint32", Source: "expression", Expression: "pt_first + pt_second", DependsOn: []string{"pt_first", "pt_second"},
	}})
	start := make(chan struct{})
	finished := make(chan struct{})
	var readers sync.WaitGroup
	for range 4 {
		readers.Add(1)
		go func() {
			defer readers.Done()
			<-start
			for {
				if err := checkAtomicSnapshot(store.Snapshot()); err != nil {
					t.Error(err)
					return
				}
				select {
				case <-finished:
					return
				default:
				}
			}
		}()
	}
	close(start)
	for i := uint16(1); i <= 1000; i++ {
		data := binary.BigEndian.AppendUint16(nil, i)
		data = binary.BigEndian.AppendUint16(data, i)
		batch := store.ApplyTask("dev_meter", "task_read", holdingResult(data), time.Unix(int64(i), 0))
		if err := checkAtomicSnapshot(batch); err != nil {
			t.Error(err)
			break
		}
	}
	close(finished)
	readers.Wait()
}

func checkAtomicSnapshot(values []point.PointValue) error {
	if len(values) != 3 {
		return fmt.Errorf("expected three points, got %+v", values)
	}
	first, second, sum := values[0], values[1], values[2]
	if first.Quality == point.QualityInit && second.Quality == point.QualityInit && sum.Quality == point.QualityInit {
		return nil
	}
	n, ok := first.EngValue.(uint16)
	if !ok || n == 0 || second.EngValue != n || sum.EngValue != uint32(n)*2 ||
		first.Quality != point.QualityGood || second.Quality != point.QualityGood || sum.Quality != point.QualityGood ||
		!first.SampledAt.Equal(second.SampledAt) || !first.SampledAt.Equal(sum.SampledAt) ||
		first.Revision+1 != second.Revision || second.Revision+1 != sum.Revision {
		return fmt.Errorf("inconsistent task snapshot: %+v", values)
	}
	return nil
}

func TestStoreStaleAndVirtualQualityCascade(t *testing.T) {
	store := newPointStore(t, []config.Task{
		{ID: "task_left", FunctionCode: 3, Quantity: 1},
		{ID: "task_right", FunctionCode: 3, Quantity: 1},
	}, []config.Point{
		{ID: "pt_left", TaskID: "task_left", DataType: "uint16", StaleAfterMS: 50},
		{ID: "pt_right", TaskID: "task_right", DataType: "uint16"},
	}, []config.VirtualPoint{
		{ID: "pt_final", DataType: "uint16", Source: "expression", Expression: "pt_sum * 2", DependsOn: []string{"pt_sum"}},
		{ID: "pt_sum", DataType: "uint16", Source: "expression", Expression: "pt_left + pt_right", DependsOn: []string{"pt_left", "pt_right"}},
	})
	at := time.Unix(100, 0)
	assertCascade(t, store.ApplyTask("dev_meter", "task_left", holdingResult([]byte{0, 3}), at), point.QualityGood, point.QualityInit, nil, time.Time{})
	assertCascade(t, store.ApplyTask("dev_meter", "task_right", holdingResult([]byte{0, 4}), at), point.QualityGood, point.QualityGood, uint16(14), at)
	if batch := store.ScanStale(at.Add(49 * time.Millisecond)); len(batch) != 0 {
		t.Fatalf("expired before threshold: %+v", batch)
	}
	expired := store.ScanStale(at.Add(50 * time.Millisecond))
	assertCascade(t, expired, point.QualityStale, point.QualityStale, uint16(14), at)
	if expired[0].LastGoodValue != uint16(3) || !expired[0].LastGoodAt.Equal(at) || !expired[0].SampledAt.Equal(at) {
		t.Fatalf("stale sample lost prior value or timestamp: %+v", expired[0])
	}
	if batch := store.ScanStale(at.Add(time.Second)); len(batch) != 0 {
		t.Fatalf("repeated stale event: %+v", batch)
	}

	later := at.Add(time.Second)
	assertCascade(t, store.PauseTask("dev_meter", "task_right", later), point.QualityPaused, point.QualityStale, uint16(14), at)
	exception := modbus.TransactionResult{Response: modbus.Response{ExceptionCode: 2}, Err: errors.New("Modbus exception")}
	assertCascade(t, store.ApplyTask("dev_meter", "task_right", exception, later), point.QualityInvalid, point.QualityInvalid, uint16(14), at)
	commFailure := modbus.TransactionResult{Err: errors.New("read timeout")}
	assertCascade(t, store.ApplyTask("dev_meter", "task_left", commFailure, later), point.QualityBadComm, point.QualityBadComm, uint16(14), at)
	assertCascade(t, store.ApplyTask("dev_meter", "task_left", holdingResult([]byte{0, 5}), later), point.QualityGood, point.QualityInvalid, uint16(14), at)
	assertCascade(t, store.ApplyTask("dev_meter", "task_right", holdingResult([]byte{0, 6}), later), point.QualityGood, point.QualityGood, uint16(22), later)
	assertCascade(t, store.PauseTask("dev_meter", "task_right", later.Add(time.Millisecond)), point.QualityPaused, point.QualityPaused, uint16(22), later)
}

func TestStorePeriodicStaleScanner(t *testing.T) {
	store := newPointStore(t, []config.Task{{ID: "task_read", FunctionCode: 3, Quantity: 1}}, []config.Point{{
		ID: "pt_count", TaskID: "task_read", DataType: "uint16", StaleAfterMS: 50,
	}}, nil)
	at := time.Now().Add(-time.Second)
	store.ApplyTask("dev_meter", "task_read", holdingResult([]byte{0, 8}), at)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	updates := make(chan []point.PointValue, 1)
	finished := make(chan error, 1)
	go func() {
		finished <- store.RunStaleScanner(ctx, time.Millisecond, func(batch []point.PointValue) { updates <- batch })
	}()
	select {
	case batch := <-updates:
		if len(batch) != 1 || batch[0].Quality != point.QualityStale || batch[0].LastGoodValue != uint16(8) || !batch[0].LastGoodAt.Equal(at) {
			t.Errorf("scanner batch: %+v", batch)
		}
	case <-ctx.Done():
		t.Error("scanner did not publish")
	}
	cancel()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("scanner did not stop")
	}
}

func assertCascade(t *testing.T, batch []point.PointValue, physical, virtual point.Quality, final any, lastGoodAt time.Time) {
	t.Helper()
	if virtual == point.QualityInit {
		if len(batch) != 1 || batch[0].Quality != physical {
			t.Fatalf("batch with uninitialized dependency: %+v", batch)
		}
		return
	}
	if len(batch) != 3 || batch[0].Quality != physical || batch[1].PointID != "pt_sum" || batch[2].PointID != "pt_final" ||
		batch[1].Quality != virtual || batch[2].Quality != virtual || batch[2].LastGoodValue != final || !batch[2].LastGoodAt.Equal(lastGoodAt) {
		t.Fatalf("want physical %s, virtual %s and final last good %v at %s; got %+v", physical, virtual, final, lastGoodAt, batch)
	}
}

func holdingResult(data []byte) modbus.TransactionResult {
	return modbus.TransactionResult{Response: modbus.Response{Function: modbus.FCReadHoldingRegisters, Data: data}}
}

func newPointStore(t *testing.T, tasks []config.Task, points []config.Point, virtuals []config.VirtualPoint) *point.Store {
	t.Helper()
	store, err := point.NewStore(&config.Bundle{
		Templates: []config.DeviceTemplate{{ID: "tpl_meter", Version: "1.0.0", Tasks: tasks, Points: points, VirtualPoints: virtuals}},
		Devices:   []config.DeviceInstance{{ID: "dev_meter", TemplateID: "tpl_meter", TemplateVersion: "1.0.0"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func TestVirtualExpressionCanReferenceHyphenatedPointID(t *testing.T) {
	for _, tc := range []struct {
		name, expression string
		dependencies     []string
		want             uint16
	}{
		{"local", "pt_power-in * 2", []string{"pt_power-in"}, 14},
		{"qualified", "dev-meter.pt_power-in * 2", []string{"dev-meter.pt_power-in"}, 14},
		{"longest name and subtraction", "pt_power-in-long - pt_power-in", []string{"pt_power-in", "pt_power-in-long"}, 5},
		{"subtraction adjacent to a point", "pt_power-in-pt_power", []string{"pt_power-in", "pt_power"}, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bundle := &config.Bundle{
				SchemaVersion: 1,
				System:        config.System{HistoryMaxMB: 16, ForwardQueueMaxMB: 8},
				Channels: []config.Channel{{
					ID: "ch_tcp", Mode: "tcp", Network: &config.Network{Host: "127.0.0.1", Port: 1502},
				}},
				Templates: []config.DeviceTemplate{{
					ID: "tpl_meter", Version: "1.0.0",
					Tasks: []config.Task{{ID: "task_read", Mode: "event", FunctionCode: 3, Quantity: 3}},
					Points: []config.Point{
						{ID: "pt_power-in", TaskID: "task_read", DataType: "uint16"},
						{ID: "pt_power", TaskID: "task_read", Address: 1, DataType: "uint16"},
						{ID: "pt_power-in-long", TaskID: "task_read", Address: 2, DataType: "uint16"},
					},
					VirtualPoints: []config.VirtualPoint{{
						ID: "pt_calculated", DataType: "uint16", Source: "expression",
						Expression: tc.expression, DependsOn: tc.dependencies,
					}},
				}},
				Devices: []config.DeviceInstance{{
					ID: "dev-meter", ChannelID: "ch_tcp", SlaveID: 1, TemplateID: "tpl_meter", TemplateVersion: "1.0.0",
				}},
			}
			for _, issue := range bundle.Validate() {
				if issue.Severity == "error" {
					t.Fatalf("fixture failed static validation: %+v", issue)
				}
			}
			store, err := point.NewStore(bundle)
			if err != nil {
				t.Fatal(err)
			}
			batch := store.ApplyTask("dev-meter", "task_read", holdingResult([]byte{0, 7, 0, 3, 0, 12}), time.Unix(100, 0))
			if len(batch) != 4 || batch[0].Quality != point.QualityGood || batch[3].Quality != point.QualityGood || batch[3].EngValue != tc.want {
				t.Fatalf("%q with dependencies %v: %+v, want good %d", tc.expression, tc.dependencies, batch, tc.want)
			}
		})
	}
}
