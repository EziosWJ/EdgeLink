package script

import (
	"fmt"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/storage"
	lua "github.com/yuin/gopher-lua"
)

type plan struct {
	id      string
	fn      *lua.LFunction
	every   time.Duration
	at      time.Time
	zone    *time.Location
	catchup bool
}

func (p plan) slot(now time.Time) time.Time {
	if p.every > 0 {
		return time.UnixMilli(now.UnixMilli() / p.every.Milliseconds() * p.every.Milliseconds())
	}
	now = now.In(p.zone)
	at := time.Date(now.Year(), now.Month(), now.Day(), p.at.Hour(), p.at.Minute(), 0, 0, p.zone)
	if at.After(now) {
		at = at.AddDate(0, 0, -1)
	}
	return at
}

func (w *worker) register(daily bool) lua.LGFunction {
	return func(l *lua.LState) int {
		if !w.initializing || w.mode != "on_interval" || w.runner.db == nil || w.id.DeviceID == "" || len(w.plans) >= 16 {
			l.RaiseError("schedule registration requires a persistent device interval initializer")
		}
		opts := l.CheckTable(3)
		p := plan{fn: l.CheckFunction(2)}
		id, ok := opts.RawGetString("id").(lua.LString)
		if !ok || len(id) == 0 || len(id) > 64 {
			l.RaiseError("schedule requires id")
		}
		p.id = string(id)
		for _, old := range w.plans {
			if p.id == old.id {
				l.RaiseError("duplicate plan id")
			}
		}
		switch opts.RawGetString("missed").String() {
		case "run_once":
			p.catchup = true
		case "skip", "nil":
		default:
			l.RaiseError("invalid missed policy")
		}
		if daily {
			zone, err := time.LoadLocation(opts.RawGetString("timezone").String())
			if err != nil || zone == time.Local {
				l.RaiseError("explicit timezone required")
			}
			p.zone = zone
			p.at, err = time.Parse("15:04", l.CheckString(1))
			if err != nil || p.at.Format("15:04") != l.CheckString(1) {
				l.RaiseError("expected HH:MM")
			}
		} else {
			ms := l.CheckNumber(1)
			if ms < minIntervalMS || ms > 86400000 || ms != lua.LNumber(int64(ms)) {
				l.RaiseError("interval must be 500..86400000 ms")
			}
			p.every = time.Duration(ms) * time.Millisecond
			if p.every < w.interval {
				l.RaiseError("plan interval below trigger resolution")
			}
		}
		w.plans = append(w.plans, p)
		return 0
	}
}

func (w *worker) runPlans(now time.Time) error {
	scope := storage.Scope{Device: w.id.DeviceID, Script: w.id.ScriptID, Version: w.runner.versions[w.id.DeviceID]}
	db, ctx := w.runner.db, w.runner.ctx
	for _, p := range w.plans {
		kind := "inspection/" + scope.Script + "/" + p.id
		old, ok, err := db.State(ctx, scope, kind, true)
		if err != nil {
			return err
		}
		slot := p.slot(now)
		ms := slot.UnixMilli()
		if last, valid := old.(float64); valid && int64(last) >= ms {
			continue
		}
		event := map[string]any{"plan_id": p.id, "planned_ms": ms, "actual_ms": now.UnixMilli(), "status": "skipped"}
		if (ok && p.catchup) || now.Sub(slot) < w.interval {
			w.qualities = map[string]any{}
			err = w.resume(p.fn, map[string]any{"planned_ms": ms, "actual_ms": now.UnixMilli()})
			event["quality"] = w.qualities
			event["status"] = "ok"
			if len(w.qualities) == 0 {
				event["status"] = "unverified"
			}
			for _, q := range w.qualities {
				if q != "good" {
					event["status"] = "invalid"
				}
			}
			w.qualities = nil
			if err != nil {
				event["status"] = "failed"
				event["error"] = err.Error()
			}
		}
		c := storage.RecordCommit{Identity: fmt.Sprint(ms), Next: ms, Expected: old}
		if err = db.Record(ctx, scope, kind, event, &c); err != nil {
			return err
		}
	}
	return nil
}
