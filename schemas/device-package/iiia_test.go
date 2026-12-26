package devicepackage_test

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/devicepackage"
	"github.com/EziosWJ/EdgeLink/internal/point"
	lua "github.com/yuin/gopher-lua"
)

const dir = "../../examples/devices/feeder-iiia/"

func read(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(dir + path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func luaValue(l *lua.LState, value any) lua.LValue {
	switch x := value.(type) {
	case []any:
		a := l.NewTable()
		for _, item := range x {
			a.Append(luaValue(l, item))
		}
		return a
	case map[string]any:
		a := l.NewTable()
		for k, v := range x {
			a.RawSetString(k, luaValue(l, v))
		}
		return a
	case float64:
		return lua.LNumber(x)
	case string:
		return lua.LString(x)
	default:
		panic(fmt.Sprintf("unsupported fixture value %T", x))
	}
}

type request struct {
	FC       int   `json:"fc"`
	Address  int   `json:"address"`
	Quantity int   `json:"quantity,omitempty"`
	Values   []int `json:"values,omitempty"`
}
type scenario struct {
	ID, Fixture, Source string
	Timeout             int `json:"timeout_ms"`
	Actions             []string
	Expect              struct {
		Requests  []request
		Responses []any
		Fields    map[string]float64
	}
}

func TestIIIA(t *testing.T) {
	pkg, err := devicepackage.Load(dir, devicepackage.Runtime{Version: "1.0.0"})
	if err != nil {
		t.Fatal(err)
	}
	tpl := pkg.Draft().Templates[0]
	old, err := config.Load("../../examples/modbussim-feeder-iiia-config.json")
	if err != nil {
		t.Fatal(err)
	}
	original := old.Templates[0]
	if len(tpl.Scripts) != 1 || tpl.Scripts[0].Source != string(read(t, "business.lua")) {
		t.Fatal("business.lua binding")
	}
	original.Scripts = tpl.Scripts
	if !reflect.DeepEqual(original, tpl) {
		t.Fatal("template drift outside scripts")
	}
	t.Run("business", func(t *testing.T) { testBusiness(t, tpl.Scripts[0]) })
	var cases []scenario
	if err = json.Unmarshal(read(t, "tests/scenarios.json"), &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) != 3 {
		t.Fatal("expected F01, F02, F03")
	}
	for i, c := range cases {
		if c.ID != fmt.Sprintf("F%02d", i+1) {
			t.Fatal(c.ID)
		}
		t.Run(c.ID, func(t *testing.T) { runCase(t, tpl, c) })
	}
}

func runCase(t *testing.T, tpl config.DeviceTemplate, c scenario) {
	var fixture map[string]any
	if err := json.Unmarshal(read(t, "simulator/registers.json"), &fixture); err != nil {
		t.Fatal(err)
	}
	if fixture["fixture"] != c.Fixture || c.Source != "protocol.md#"+c.ID {
		t.Fatal("fixture or source mismatch")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(c.Timeout)*time.Millisecond)
	defer cancel()
	l := lua.NewState(lua.Options{SkipOpenLibs: true})
	defer l.Close()
	l.SetContext(ctx)
	lua.OpenBase(l)
	for _, key := range []string{"dofile", "loadfile", "load", "loadstring", "require", "module"} {
		l.SetGlobal(key, lua.LNil)
	}
	if err := l.DoFile(dir + "simulator/behavior.lua"); err != nil {
		t.Fatal(err)
	}
	call := func(fn, arg lua.LValue) lua.LValue {
		t.Helper()
		if err := l.CallByParam(lua.P{Fn: fn, NRet: 1, Protect: true}, arg); err != nil {
			t.Fatal(err)
		}
		v := l.Get(-1)
		l.Pop(1)
		return v
	}
	model := call(l.Get(-1), luaValue(l, fixture))
	index := 0
	fields := map[string]float64{}
	send := func(r request, points []config.Point) {
		t.Helper()
		if index >= len(c.Expect.Requests) || index >= len(c.Expect.Responses) {
			t.Fatalf("unexpected frame %d: %+v", index+1, r)
		}
		want := c.Expect.Requests[index]
		if !reflect.DeepEqual(r, want) {
			t.Fatalf("frame %d: got %+v want %+v", index+1, r, want)
		}
		data, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		var arg any
		if err := json.Unmarshal(data, &arg); err != nil {
			t.Fatal(err)
		}
		result := call(model, luaValue(l, arg)).(*lua.LTable)
		expected := luaValue(l, c.Expect.Responses[index]).(*lua.LTable)
		expected.ForEach(func(k, v lua.LValue) {
			if got := result.RawGet(k); got != v {
				t.Fatalf("frame %d response[%s]: got %s want %s", index+1, k, got, v)
			}
		})
		result.ForEach(func(k, v lua.LValue) {
			if expected.RawGet(k) == lua.LNil {
				t.Fatalf("frame %d unexpected %s=%s", index+1, k, v)
			}
		})
		index++
		payload := make([]byte, 2*result.Len())
		for i := 0; i < result.Len(); i++ {
			binary.BigEndian.PutUint16(payload[2*i:], uint16(result.RawGetInt(i+1).(lua.LNumber)))
		}
		for _, p := range points {
			_, eng, err := point.Decode(p, config.Task{StartAddress: r.Address, Quantity: r.Quantity, FunctionCode: r.FC}, payload)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := c.Expect.Fields[p.ID]; ok {
				var value float64
				if _, err = fmt.Sscan(fmt.Sprint(eng), &value); err != nil {
					t.Fatal(err)
				}
				fields[p.ID] = value
			}
		}
	}
	for _, action := range c.Actions {
		switch action {
		case "select_overcurrent":
			call(model, luaValue(l, map[string]any{"action": action}))
		case "invalid_index":
			send(request{FC: 16, Address: 8120, Values: []int{1}}, nil)
		case "write_readonly":
			send(request{FC: 16, Address: 8121, Values: []int{0}}, nil)
		case "unsupported_fc":
			send(request{FC: 4, Address: 8121, Quantity: 1}, nil)
		case "read_snapshot":
			send(request{FC: 3, Address: 8121, Quantity: 16}, nil)
		case "query_latest":
			q := tpl.ControlTemplates[0]
			if q.ID != "query_fault" || string(q.Params[0].Min) != "0" || string(q.Params[0].Max) != "0" {
				t.Fatal("unsafe index range")
			}
			for _, step := range q.Steps {
				r := request{FC: step.FunctionCode, Address: *step.Address, Quantity: step.Quantity}
				if step.Type == "modbus_write" {
					r.Values = []int{0}
				}
				send(r, step.ReadFields)
			}
		default:
			var task config.Task
			for _, v := range tpl.Tasks {
				if action == "read_"+v.ID {
					task = v
				}
			}
			if task.ID == "" {
				t.Fatal(action)
			}
			var points []config.Point
			for _, p := range tpl.Points {
				if p.TaskID == task.ID {
					points = append(points, p)
				}
			}
			send(request{FC: task.FunctionCode, Address: task.StartAddress, Quantity: task.Quantity}, points)
		}
	}
	if index != len(c.Expect.Requests) || index != len(c.Expect.Responses) || !maps.Equal(fields, c.Expect.Fields) {
		t.Fatalf("%d frames, fields %v want %v", index, fields, c.Expect.Fields)
	}
}

// Exercise the bound source separately from the simulator, with read-only host stubs.
func testBusiness(t *testing.T, script config.Script) {
	if !script.Enabled || script.Trigger.Mode != "on_point_change" || !reflect.DeepEqual(script.Trigger.Points, []string{"current_fault_code"}) {
		t.Fatal("unexpected trigger")
	}
	l := lua.NewState(lua.Options{SkipOpenLibs: true})
	defer l.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	l.SetContext(ctx)
	if err := l.DoString(`
point = {get = function(id) if id == "current_fault_code" then return sample end end}
log = {
  info = function(msg, fields) result = fields.code end,
  warn = function(msg) result = "warning" end
}
`); err != nil {
		t.Fatal(err)
	}
	for _, quality := range []string{"good", "bad", "missing"} {
		sample := lua.LValue(lua.LNil)
		if quality != "missing" {
			sample = luaValue(l, map[string]any{"quality": quality, "value": float64(3)})
		}
		l.SetGlobal("sample", sample)
		l.SetGlobal("result", lua.LNil)
		if err := l.DoString(script.Source); err != nil {
			t.Fatal(err)
		}
		want := lua.LValue(lua.LString("warning"))
		if quality == "good" {
			want = lua.LNumber(3)
		}
		if got := l.GetGlobal("result"); got != want {
			t.Fatalf("%s: got %s want %s", quality, got, want)
		}
	}
}
