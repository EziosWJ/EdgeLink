package script

import (
	"errors"

	"github.com/EziosWJ/EdgeLink/internal/storage"
	lua "github.com/yuin/gopher-lua"
)

func (w *worker) persist(op string) lua.LGFunction {
	return func(l *lua.LState) int {
		db := w.runner.db
		a := storage.Scope{Device: w.id.DeviceID, Script: w.id.ScriptID, Version: w.runner.versions[w.id.DeviceID]}
		key := l.CheckString(1)
		ctx := l.Context()
		fail := func(err error) int {
			switch op {
			case "query":
				l.Push(lua.LNil)
				l.Push(lua.LNil)
				l.Push(lua.LString(err.Error()))
				return 3
			case "state", "save", "commit":
				return pushOK(l, err)
			}
			return pushResult(l, lua.LNil, err)
		}
		if db == nil || a.Device == "" {
			return fail(errors.New("device storage unavailable"))
		}
		if key == "" || len(key) > maxDataBytes {
			return fail(errors.New("invalid key"))
		}
		switch op {
		case "load", "checkpoint":
			v, ok, err := db.State(ctx, a, key, op == "checkpoint")
			if err == nil && !ok && op == "load" {
				return pushResult(l, l.Get(2), nil)
			}
			return pushResult(l, toLua(l, v), err)
		case "state":
			budget := maxDataBytes
			v, err := readData(l, l.CheckAny(2), &budget, 0)
			if err == nil {
				err = db.SaveState(ctx, a, key, v)
			}
			return pushOK(l, err)
		case "exists":
			ok, err := db.RecordExists(ctx, a.Device, key, l.CheckString(2))
			return pushResult(l, lua.LBool(ok), err)
		case "query":
			var f storage.RecordFilter
			if l.Get(2) != lua.LNil {
				opts := l.CheckTable(2)
				for name, dest := range map[string]*int64{"from_ms": &f.FromMS, "to_ms": &f.ToMS, "limit": &f.Limit, "cursor": &f.Cursor} {
					if v := opts.RawGetString(name); v != lua.LNil {
						n, ok := v.(lua.LNumber)
						if !ok || n < 0 || n != lua.LNumber(int64(n)) {
							return fail(errors.New("invalid " + name))
						}
						*dest = int64(n)
					}
				}
			}
			items, next, err := db.Records(ctx, a.Device, key, f)
			if err != nil {
				return fail(err)
			}
			l.Push(toLua(l, items))
			if next == 0 {
				l.Push(lua.LNil)
			} else {
				l.Push(lua.LNumber(next))
			}
			l.Push(lua.LNil)
			return 3
		default:
			data, err := readFields(l, l.CheckTable(2))
			if err != nil {
				return fail(err)
			}
			var c *storage.RecordCommit
			if op == "commit" {
				opts, err := readFields(l, l.CheckTable(3))
				if err != nil {
					return fail(err)
				}
				c = &storage.RecordCommit{Expected: opts["expected_checkpoint"], Next: opts["checkpoint"]}
				if v, ok := opts["unique_key"]; ok {
					id, ok := v.(string)
					if !ok || id == "" {
						return fail(errors.New("unique_key must be a nonempty string"))
					}
					c.Identity = id
				}
			}
			return pushOK(l, db.Record(ctx, a, key, data, c))
		}
	}
}
