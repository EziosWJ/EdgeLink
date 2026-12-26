package devicesim

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/control"
	"github.com/EziosWJ/EdgeLink/internal/devicepackage"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/point"
	lua "github.com/yuin/gopher-lua"
)

type Scenario struct {
	ID, Source string
	Actions    []string
	Timeout    int `json:"timeout_ms"`
	Expect     Expectations
}
type Expectations struct {
	Requests  []any          `json:"requests"`
	Responses []any          `json:"responses"`
	Fields    map[string]any `json:"fields,omitempty"`
}
type Result struct {
	ID       string         `json:"id"`
	Source   string         `json:"source"`
	Status   string         `json:"status"`
	Message  string         `json:"message,omitempty"`
	Frames   []Frame        `json:"frames"`
	Fields   map[string]any `json:"fields"`
	Expected Expectations   `json:"expected"`
}

func Cases(p *devicepackage.Package) ([]Scenario, error) {
	var cases []Scenario
	err := json.Unmarshal(p.File("tests/scenarios.json"), &cases)
	return cases, err
}

type request struct {
	req    modbus.Request
	points []config.Point
}

func expand(t config.DeviceTemplate, action string) ([]request, error) {
	single := func(fc byte, addr, n int, data []byte) []request {
		return []request{{req: modbus.Request{Function: modbus.FunctionCode(fc), Address: uint16(addr), Quantity: uint16(n), Data: data, SlaveID: 10}}}
	}
	for _, task := range t.Tasks {
		if action != "read_"+task.ID {
			continue
		}
		r := single(byte(task.FunctionCode), task.StartAddress, task.Quantity, nil)
		for _, p := range t.Points {
			if p.TaskID == task.ID {
				r[0].points = append(r[0].points, p)
			}
		}
		return r, nil
	}
	for _, c := range t.ControlTemplates {
		if action != c.ID && !(action == "query_latest" && c.ID == "query_fault") {
			continue
		}
		params := map[string]any{}
		for _, v := range c.Params {
			if v.Default != nil {
				params[v.Name] = v.Default
			}
		}
		steps, err := control.PreviewSteps(c, params, 10)
		if err != nil {
			return nil, err
		}
		var reqs []request
		for i, r := range steps {
			reqs = append(reqs, request{r, c.Steps[i].ReadFields})
		}
		return reqs, nil
	}
	if t.ID == "tpl_feeder_iiia" {
		switch action {
		case "read_snapshot":
			return single(3, 8121, 16, nil), nil
		case "invalid_index":
			return single(16, 8120, 1, []byte{0, 1}), nil
		case "write_readonly":
			return single(16, 8121, 1, []byte{0, 0}), nil
		case "unsupported_fc":
			return single(4, 8121, 1, nil), nil
		}
	}
	return nil, fmt.Errorf("unbound action %q", action)
}

func words(data []byte) []any {
	var out []any
	for len(data) >= 2 {
		out = append(out, float64(binary.BigEndian.Uint16(data)))
		data = data[2:]
	}
	return out
}

func Run(parent context.Context, p *devicepackage.Package, c Scenario, o Options) (out Result) {
	out = Result{ID: c.ID, Source: c.Source, Status: "fail", Expected: c.Expect, Fields: map[string]any{}}
	fail := func(i int, err error) Result { out.Message = fmt.Sprintf("frame %d: %v", i, err); return out }
	if o.Transport != "rtu" && o.Transport != "tcp" {
		return fail(0, fmt.Errorf("refusing target %q", o.Transport))
	}
	if c.Timeout < 1 || c.Timeout > 60000 {
		return fail(0, fmt.Errorf("timeout_ms outside 1..60000"))
	}
	ctx, cancel := context.WithTimeout(parent, time.Duration(c.Timeout)*time.Millisecond)
	defer cancel()
	var pair link
	var m *model
	var err error
	if o.Replay == nil {
		pair, err = connect(ctx, o.Transport)
		if err != nil {
			return fail(0, err)
		}
		defer pair.close()
		m, err = newModel(ctx, p)
		if err != nil {
			return fail(0, err)
		}
		defer m.l.Close()
	}
	t := p.Draft().Templates[0]
	frameNumber := 0
	send := func(step request) error {
		frameNumber = len(out.Frames) + 1
		i := len(out.Frames)
		r := step.req
		got := map[string]any{"fc": float64(r.Function), "address": float64(r.Address)}
		if len(r.Data) > 0 {
			got["values"] = words(r.Data)
		} else {
			got["quantity"] = float64(r.Quantity)
		}
		if i >= len(c.Expect.Requests) || i >= len(c.Expect.Responses) {
			return fmt.Errorf("unexpected request %v", got)
		}
		if !reflect.DeepEqual(got, c.Expect.Requests[i]) {
			return fmt.Errorf("request %v expected %v", got, c.Expect.Requests[i])
		}
		var frame Frame
		res, err := exchange(ctx, pair, m, o, i, r, &frame)
		out.Frames = append(out.Frames, frame)
		if err != nil {
			return err
		}
		var actual any = words(res.Data)
		if res.ExceptionCode != 0 {
			actual = map[string]any{"exception": float64(res.ExceptionCode)}
		} else if len(r.Data) > 0 {
			actual = map[string]any{"written": float64(r.Quantity)}
		}
		if !reflect.DeepEqual(actual, c.Expect.Responses[i]) {
			return fmt.Errorf("response %v expected %v", actual, c.Expect.Responses[i])
		}
		if res.ExceptionCode != 0 {
			if len(step.points) > 0 {
				return fmt.Errorf("device exception %d", res.ExceptionCode)
			}
			return nil
		}
		for _, pt := range step.points {
			_, eng, e := point.Decode(pt, config.Task{StartAddress: int(r.Address), Quantity: int(r.Quantity), FunctionCode: int(r.Function)}, res.Data)
			if e != nil {
				return e
			}
			raw, e := json.Marshal(eng)
			if e != nil {
				return e
			}
			var v any
			if e = json.Unmarshal(raw, &v); e != nil {
				return e
			}
			out.Fields[pt.ID] = v
		}
		return nil
	}
	host, err := newBusiness(ctx, p, &out, send)
	if err != nil {
		return fail(0, err)
	}
	defer host.close()
	for _, action := range c.Actions {
		if id, ok := strings.CutPrefix(action, "run:"); ok {
			if err = host.run(id); err != nil {
				return fail(frameNumber, err)
			}
			continue
		}
		if action == "select_overcurrent" && t.ID == "tpl_feeder_iiia" || strings.HasPrefix(action, "fixture:") {
			if m != nil {
				ack, e := m.call(value(m.l, map[string]any{"action": strings.TrimPrefix(action, "fixture:")}))
				err = e
				if e == nil && strings.HasPrefix(action, "fixture:") && ack != lua.LTrue {
					err = fmt.Errorf("unacknowledged fixture action %s", action)
				}
				if err != nil {
					return fail(len(out.Frames)+1, err)
				}
			}
			continue
		}
		requests, err := expand(t, action)
		if err != nil {
			return fail(len(out.Frames)+1, err)
		}
		for _, step := range requests {
			if err = send(step); err != nil {
				return fail(frameNumber, err)
			}
			if err = host.observe(step.points); err != nil {
				return fail(frameNumber, err)
			}
		}
	}
	n := len(out.Frames)
	if n != len(c.Expect.Requests) || n != len(c.Expect.Responses) || (o.Replay != nil && len(o.Replay) != n) {
		return fail(n+1, fmt.Errorf("frame count mismatch"))
	}
	for id, want := range c.Expect.Fields {
		if err = host.measure(ctx, id); err != nil {
			return fail(n, err)
		}
		if got, ok := out.Fields[id]; !ok || !reflect.DeepEqual(got, want) {
			return fail(n, fmt.Errorf("field %s got %v expected %v", id, got, want))
		}
	}
	out.Status = "pass"
	return out
}
