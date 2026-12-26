package script

import (
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"reflect"
	"strconv"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/control"
	lua "github.com/yuin/gopher-lua"
)

const (
	maxStateKeys = 256
	maxDataBytes = 4096
	maxDataDepth = 16
)

func (w *worker) bindAPI() {
	for name, methods := range map[string]map[string]lua.LGFunction{
		"schedule": {"daily": w.register(true), "every": w.register(false)},
		"point":    {"get": w.getPoint, "set": w.setPoint},
		"task":     {"trigger": w.triggerTask, "enable": w.enableTask},
		"control":  {"execute": w.executeControl, "await": w.awaitControl},
		"record":   {"save": w.persist("save"), "commit": w.persist("commit"), "exists": w.persist("exists"), "checkpoint": w.persist("checkpoint"), "query": w.persist("query")},
		"state":    {"get": w.getState, "set": w.setState, "load": w.persist("load"), "save": w.persist("state")},
		"log":      {"info": w.logMessage(slog.LevelInfo), "warn": w.logMessage(slog.LevelWarn)},
	} {
		w.lua.SetGlobal(name, w.lua.SetFuncs(w.lua.NewTable(), methods))
	}
}

func (w *worker) localReference(name string) (reference, error) {
	ref, err := resolveReference(w.id.DeviceID, name)
	if err == nil && w.runner.versions[w.id.DeviceID] != "" && ref.device != w.id.DeviceID {
		return reference{}, errors.New("package scripts require a local reference")
	}
	return ref, err
}

func (w *worker) getPoint(l *lua.LState) int {
	ref, err := w.localReference(l.CheckString(1))
	if err != nil {
		l.ArgError(1, err.Error())
	}
	value, ok := w.runner.points.Get(ref.device, ref.id)
	if w.qualities != nil {
		q := "missing"
		if ok {
			q = string(value.Quality)
		}
		w.qualities[ref.device+"."+ref.id] = q
	}
	if !ok {
		l.Push(lua.LNil)
		return 1
	}
	result := l.NewTable()
	result.RawSetString("value", toLua(l, value.EngValue))
	result.RawSetString("raw", toLua(l, value.RawValue))
	result.RawSetString("quality", lua.LString(value.Quality))
	result.RawSetString("sampled_at", luaTime(value.SampledAt))
	result.RawSetString("last_good_value", toLua(l, value.LastGoodValue))
	result.RawSetString("last_good_at", luaTime(value.LastGoodAt))
	l.Push(result)
	return 1
}

func luaTime(at time.Time) lua.LValue {
	if at.IsZero() {
		return lua.LNil
	}
	return lua.LString(at.Format(time.RFC3339Nano))
}

func (w *worker) setPoint(l *lua.LState) int {
	ref, err := w.localReference(l.CheckString(1))
	if err != nil {
		return pushOK(l, err)
	}
	value, err := scalar(l.CheckAny(2))
	if err == nil {
		err = w.runner.runtime.SetScriptVirtualPoint(l.Context(), ref.device, ref.id, value, w.origins)
	}
	return pushOK(l, err)
}

func (w *worker) triggerTask(l *lua.LState) int {
	task := l.CheckString(1)
	device := l.OptString(2, w.id.DeviceID)
	if w.runner.versions[w.id.DeviceID] != "" && device != w.id.DeviceID {
		return pushOK(l, errors.New("package scripts require a local task"))
	}
	if task == "" || device == "" {
		return pushOK(l, errors.New("task and device IDs are required"))
	}
	return pushOK(l, w.runner.runtime.TriggerTask(l.Context(), device, task))
}

func (w *worker) enableTask(l *lua.LState) int {
	task, enabled := l.CheckString(1), l.CheckBool(2)
	device := l.OptString(3, w.id.DeviceID)
	if !w.runner.conditional[reference{device, task}] {
		return pushOK(l, errors.New("task.enable requires a configured conditional task"))
	}
	if err := l.Context().Err(); err != nil {
		return pushOK(l, err)
	}
	return pushOK(l, w.runner.runtime.SetTaskEnabled(device, task, enabled))
}

func (w *worker) executeControl(l *lua.LState) int {
	ref, err := w.localReference(l.CheckString(1))
	if err != nil {
		return pushResult(l, lua.LNil, err)
	}
	params, err := readFields(l, l.CheckTable(2))
	if err != nil {
		return pushResult(l, lua.LNil, err)
	}
	var key string
	if opts := l.Get(3); opts != lua.LNil {
		if value := l.CheckTable(3).RawGetString("idempotency_key"); value != lua.LNil {
			s, ok := value.(lua.LString)
			if !ok || len(s) > maxDataBytes {
				return pushResult(l, lua.LNil, errors.New("idempotency_key must be a string up to 4096 bytes"))
			}
			key = string(s)
		}
	}
	if w.runner.controls == nil {
		return pushResult(l, lua.LNil, errors.New("control executor is unavailable"))
	}
	execution, err := w.runner.controls.Execute(l.Context(), control.ExecuteRequest{
		DeviceID: ref.device, ControlTemplateID: ref.id, Params: params,
		IdempotencyKey: key, Source: "lua:" + w.id.ScriptID,
	})
	return pushResult(l, lua.LString(execution.ExecID), err)
}

func (w *worker) getState(l *lua.LState) int {
	l.Push(toLua(l, w.state[l.CheckString(1)]))
	return 1
}

func (w *worker) setState(l *lua.LState) int {
	key, value := l.CheckString(1), l.CheckAny(2)
	if len(key) > maxDataBytes {
		return pushOK(l, errors.New("state key exceeds 4096 bytes"))
	}
	if value == lua.LNil {
		delete(w.state, key)
		return pushOK(l, nil)
	}
	if _, exists := w.state[key]; !exists && len(w.state) >= maxStateKeys {
		return pushOK(l, errors.New("state exceeds 256 keys"))
	}
	budget := maxDataBytes
	stored, err := readData(l, value, &budget, 0)
	if err == nil {
		w.state[key] = stored
	}
	return pushOK(l, err)
}

func (w *worker) logMessage(level slog.Level) lua.LGFunction {
	return func(l *lua.LState) int {
		msg := l.CheckString(1)
		if !w.log.take(time.Now(), logsPerSec) {
			return 0
		}
		if len(msg) > maxDataBytes {
			l.ArgError(1, "log message exceeds 4096 bytes")
		}
		var attrs []slog.Attr
		if l.Get(2) != lua.LNil {
			fields, err := readFields(l, l.CheckTable(2))
			if err != nil {
				l.ArgError(2, err.Error())
			}
			nested := make([]slog.Attr, 0, len(fields))
			for key, value := range fields {
				nested = append(nested, slog.Any(key, value))
			}
			attrs = append(attrs, slog.Attr{Key: "fields", Value: slog.GroupValue(nested...)})
		}
		w.logger.LogAttrs(l.Context(), level, msg, attrs...)
		return 0
	}
}

func pushOK(l *lua.LState, err error) int {
	if err != nil {
		l.Push(lua.LFalse)
		l.Push(lua.LString(err.Error()))
		return 2
	}
	return pushResult(l, lua.LTrue, nil)
}

func pushResult(l *lua.LState, value lua.LValue, err error) int {
	if err != nil {
		l.Push(lua.LNil)
		l.Push(lua.LString(err.Error()))
	} else {
		l.Push(value)
		l.Push(lua.LNil)
	}
	return 2
}

func scalar(value lua.LValue) (any, error) {
	switch v := value.(type) {
	case lua.LBool:
		return bool(v), nil
	case lua.LString:
		if len(v) > maxStringBytes {
			return nil, fmt.Errorf("string exceeds %d bytes", maxStringBytes)
		}
		return string(v), nil
	case lua.LNumber:
		n := float64(v)
		if math.IsNaN(n) || math.IsInf(n, 0) {
			return nil, errors.New("number must be finite")
		}
		return n, nil
	}
	if value == lua.LNil {
		return nil, nil
	}
	return nil, errors.New("expected a Lua scalar")
}

func readFields(l *lua.LState, table *lua.LTable) (map[string]any, error) {
	budget := maxDataBytes
	value, err := readData(l, table, &budget, 0)
	if err != nil {
		return nil, err
	}
	fields, ok := value.(map[string]any)
	if !ok {
		return nil, errors.New("expected a table with string keys")
	}
	return fields, nil
}

// readData copies bounded data out of the VM. Its result cannot retain Lua
// functions, metatables, or mutable references back into the script.
func readData(l *lua.LState, value lua.LValue, budget *int, depth int) (any, error) {
	if depth > maxDataDepth {
		return nil, errors.New("table nesting exceeds 16 levels or contains a cycle")
	}
	size := 1
	switch v := value.(type) {
	case lua.LString:
		size = len(v)
	case lua.LNumber:
		size = 8
	}
	if err := spend(budget, size); err != nil {
		return nil, err
	}
	table, ok := value.(*lua.LTable)
	if !ok {
		return scalar(value)
	}
	var fields map[string]any
	var array []any
	for key, item := table.Next(lua.LNil); key != lua.LNil; key, item = table.Next(key) {
		checkContext(l)
		if err := spend(budget, 1); err != nil {
			return nil, err
		}
		v, err := readData(l, item, budget, depth+1)
		if err != nil {
			return nil, err
		}
		switch k := key.(type) {
		case lua.LString:
			if array != nil {
				return nil, errors.New("mixed array and string keys")
			}
			if err := spend(budget, len(k)); err != nil {
				return nil, err
			}
			if fields == nil {
				fields = make(map[string]any)
			}
			fields[string(k)] = v
		case lua.LNumber:
			if fields != nil || k != lua.LNumber(len(array)+1) {
				return nil, errors.New("expected a contiguous array starting at 1")
			}
			array = append(array, v)
		default:
			return nil, errors.New("table keys must be strings or array indices")
		}
	}
	if array != nil {
		return array, nil
	}
	if fields == nil {
		fields = make(map[string]any)
	}
	return fields, nil
}

func spend(budget *int, size int) error {
	if size > *budget {
		return errors.New("data exceeds 4096 bytes")
	}
	*budget -= size
	return nil
}

func toLua(l *lua.LState, value any) lua.LValue {
	switch v := value.(type) {
	case nil:
		return lua.LNil
	case string:
		return lua.LString(v)
	case bool:
		return lua.LBool(v)
	case json.Number:
		if n, err := strconv.ParseInt(v.String(), 10, 64); err == nil {
			return lua.LNumber(n)
		}
		if n, err := strconv.ParseFloat(v.String(), 64); err == nil && !math.IsNaN(n) && !math.IsInf(n, 0) {
			return lua.LNumber(n)
		}
		return lua.LNil
	case map[string]any:
		table := l.CreateTable(0, len(v))
		for k, elem := range v {
			table.RawSetString(k, toLua(l, elem))
		}
		return table
	case []any:
		table := l.CreateTable(len(v), 0)
		for i, elem := range v {
			table.RawSetInt(i+1, toLua(l, elem))
		}
		return table
	}
	n := reflect.ValueOf(value)
	switch n.Kind() {
	case reflect.Float32, reflect.Float64:
		return lua.LNumber(n.Float())
	case reflect.Int, reflect.Int16, reflect.Int32, reflect.Int64:
		return lua.LNumber(n.Int())
	case reflect.Uint, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return lua.LNumber(n.Uint())
	default:
		return lua.LNil
	}
}

//go:embed history.lua
var historyLibrary string
