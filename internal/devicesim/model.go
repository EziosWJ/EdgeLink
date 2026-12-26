package devicesim

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"

	"github.com/EziosWJ/EdgeLink/internal/devicepackage"
	"github.com/EziosWJ/EdgeLink/internal/modbus"
	"github.com/EziosWJ/EdgeLink/internal/script"
	lua "github.com/yuin/gopher-lua"
)

type model struct {
	l  *lua.LState
	fn lua.LValue
}

func newModel(ctx context.Context, p *devicepackage.Package) (*model, error) {
	l, fn, err := script.NewBehavior(string(p.File("simulator/behavior.lua")))
	if err != nil {
		return nil, err
	}
	l.SetContext(ctx)
	m := &model{l, fn}
	factory, err := m.call()
	if err != nil {
		l.Close()
		return nil, err
	}
	m.fn = factory
	var fixture any
	if err = json.Unmarshal(p.File("simulator/registers.json"), &fixture); err == nil {
		m.fn, err = m.call(value(l, fixture))
	}
	if err != nil || m.fn.Type() != lua.LTFunction {
		l.Close()
		return nil, fmt.Errorf("behavior.lua: expected request handler (%v)", err)
	}
	return m, nil
}

func value(l *lua.LState, v any) lua.LValue {
	switch x := v.(type) {
	case string:
		return lua.LString(x)
	case float64:
		return lua.LNumber(x)
	case []any:
		t := l.NewTable()
		for _, v := range x {
			t.Append(value(l, v))
		}
		return t
	case map[string]any:
		t := l.NewTable()
		for k, v := range x {
			t.RawSetString(k, value(l, v))
		}
		return t
	}
	return lua.LNil
}

func (m *model) call(args ...lua.LValue) (lua.LValue, error) {
	if err := m.l.CallByParam(lua.P{Fn: m.fn, NRet: 1, Protect: true}, args...); err != nil {
		return nil, err
	}
	v := m.l.Get(-1)
	m.l.Pop(1)
	return v, nil
}

func (m *model) response(req modbus.Request, fault string) (modbus.Response, error) {
	r := modbus.Response{Function: req.Function, SlaveID: req.SlaveID}
	if fault == "exception" {
		r.ExceptionCode = 4
		return r, nil
	}
	arg := m.l.NewTable()
	arg.RawSetString("address", lua.LNumber(req.Address))
	arg.RawSetString("fc", lua.LNumber(req.Function))
	arg.RawSetString("quantity", lua.LNumber(req.Quantity))
	words := m.l.NewTable()
	for i := 0; i+1 < len(req.Data); i += 2 {
		words.Append(lua.LNumber(binary.BigEndian.Uint16(req.Data[i:])))
	}
	arg.RawSetString("values", words)
	v, e := m.call(arg)
	if e != nil {
		return r, e
	}
	t, ok := v.(*lua.LTable)
	if !ok {
		return r, fmt.Errorf("missing simulator response")
	}
	if x := t.RawGetString("exception"); x != lua.LNil {
		n, ok := x.(lua.LNumber)
		if !ok || n < 1 || n > 255 || n != lua.LNumber(byte(n)) {
			return r, fmt.Errorf("invalid exception")
		}
		r.ExceptionCode = byte(n)
	} else if len(req.Data) > 0 {
		if t.RawGetString("written") != lua.LNumber(req.Quantity) {
			return r, fmt.Errorf("invalid write count")
		}
		pdu, _ := modbus.EncodePDU(req)
		r.Data = pdu[1:5]
	} else {
		if t.Len() != int(req.Quantity) {
			return r, fmt.Errorf("response length %d, expected %d", t.Len(), req.Quantity)
		}
		for i := 1; i <= t.Len(); i++ {
			n, ok := t.RawGetInt(i).(lua.LNumber)
			if !ok || lua.LNumber(uint16(n)) != n {
				return r, fmt.Errorf("invalid register %d", i)
			}
			r.Data = binary.BigEndian.AppendUint16(r.Data, uint16(n))
		}
	}
	return r, nil
}
