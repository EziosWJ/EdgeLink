package script

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/control"
	lua "github.com/yuin/gopher-lua"
)

type waiter interface {
	Wait(context.Context, string) (control.Execution, error)
}
type pendingControl struct {
	req     control.ExecuteRequest
	timeout time.Duration
}

func (w *worker) awaitControl(l *lua.LState) int {
	fail := func(code, msg string) int {
		l.Push(lua.LNil)
		l.Push(toLua(l, map[string]any{"code": code, "message": msg, "retryable": false}))
		return 2
	}
	if _, ok := w.runner.controls.(waiter); !ok || w.mode == "on_control" || w.id.DeviceID == "" {
		return fail("Rejected", "requires device scope outside a control sequence")
	}
	ref, err := resolveReference(w.id.DeviceID, l.CheckString(1))
	if err != nil || ref.device != w.id.DeviceID {
		return fail("InvalidControl", "invalid local control reference")
	}
	params, err := readFields(l, l.CheckTable(2))
	if err != nil {
		return fail("InvalidControl", err.Error())
	}
	source := "lua:" + w.id.ScriptID
	if v := w.runner.versions[w.id.DeviceID]; v != "" {
		source += "@" + v
	}
	p := &pendingControl{req: control.ExecuteRequest{Source: source, DeviceID: ref.device, ControlTemplateID: ref.id, Params: params}, timeout: 5 * time.Second}
	if l.Get(3) != lua.LNil {
		opts := l.CheckTable(3)
		if v := opts.RawGetString("timeout_ms"); v != lua.LNil {
			n, ok := v.(lua.LNumber)
			if !ok || n < 1 || n > 30000 || n != lua.LNumber(int(n)) {
				return fail("InvalidControl", "timeout_ms must be 1..30000")
			}
			p.timeout = time.Duration(n) * time.Millisecond
		}
		if v := opts.RawGetString("idempotency_key"); v != lua.LNil {
			k, ok := v.(lua.LString)
			if !ok || len(k) == 0 || len(k) > maxDataBytes {
				return fail("InvalidControl", "invalid idempotency_key")
			}
			p.req.IdempotencyKey = fmt.Sprintf("lua/%s/%s/%s", ref.device, source, k)
		}
	}
	w.pending = p
	return l.Yield()
}

func (w *worker) resume(fn *lua.LFunction, params map[string]any) error {
	ctx, cancel := context.WithTimeout(w.runner.ctx, time.Minute)
	defer cancel()
	if w.runner.versions[w.id.DeviceID] != "" {
		remaining := 100000
		ctx = context.WithValue(ctx, loopKey{}, &remaining)
	}
	th, _ := w.lua.NewThread()
	var args []lua.LValue
	if params != nil {
		args = []lua.LValue{toLua(th, params)}
	}
	left := w.timeout
	for calls := 0; ; calls++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if left <= 0 {
			return context.DeadlineExceeded
		}
		active, stop := context.WithTimeout(ctx, left)
		th.SetContext(active)
		start := time.Now()
		state, err, _ := w.lua.Resume(th, fn, args...)
		left -= time.Since(start)
		if active.Err() != nil {
			err = active.Err()
		}
		stop()
		if err != nil || state == lua.ResumeOK {
			return err
		}
		if w.pending == nil || calls >= 32 {
			return errors.New("invalid yield or command budget exhausted")
		}
		pending := w.pending
		w.pending = nil
		args = w.waitResult(ctx, th, pending)
	}
}

func (w *worker) waitResult(parent context.Context, l *lua.LState, p *pendingControl) []lua.LValue {
	ctx, cancel := context.WithTimeout(parent, p.timeout)
	defer cancel()
	e, err := w.runner.controls.Execute(ctx, p.req)
	id := e.ExecID
	if err == nil {
		e, err = w.runner.controls.(waiter).Wait(ctx, id)
	}
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if err == nil && (id == "" || e.ExecID != id || e.DeviceID != p.req.DeviceID || e.ControlTemplateID != p.req.ControlTemplateID || e.Source != p.req.Source) {
		err = errors.New("execution identity mismatch")
	}
	if err != nil || e.Status != control.StatusSucceeded {
		code, msg := e.ErrorCode, e.ErrorMessage
		if err != nil {
			msg = err.Error()
		}
		switch {
		case errors.Is(err, context.DeadlineExceeded):
			code = "Timeout"
		case errors.Is(err, context.Canceled):
			code = "Canceled"
		case code == "":
			code = "Rejected"
		}
		return []lua.LValue{lua.LNil, toLua(l, map[string]any{"code": code, "message": msg, "retryable": code == "QueueFull" || code == "ControlBusy" || code == "DeviceUnavailable", "exec_id": id})}
	}
	steps := []any{}
	for _, s := range e.Steps {
		if s.Cleanup || s.Status == control.StatusFailed {
			continue
		}
		fields := map[string]any{}
		for _, f := range s.ReadFields {
			fields[f.ID] = f.Value
		}
		steps = append(steps, map[string]any{"id": s.StepID, "read_fields": fields})
	}
	return []lua.LValue{toLua(l, map[string]any{"exec_id": id, "steps": steps}), lua.LNil}
}
