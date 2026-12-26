package script

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/control"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

type delayed struct {
	*scriptFixture
	done chan struct{}
}

func (d delayed) Execute(_ context.Context, r control.ExecuteRequest) (control.Execution, error) {
	d.execs <- r
	return control.Execution{ExecID: "one", DeviceID: r.DeviceID, ControlTemplateID: r.ControlTemplateID, Source: r.Source, Status: control.StatusAccepted}, nil
}
func (d delayed) Wait(ctx context.Context, id string) (control.Execution, error) {
	e := control.Execution{ExecID: id, DeviceID: "meter", ControlTemplateID: "query", Source: "lua:await", Status: control.StatusRunning}
	select {
	case <-d.done:
		e.Status = control.StatusSucceeded
		e.Steps = []control.StepResult{{StepID: "read", ReadFields: []control.ReadFieldResult{{ID: "code", Value: 3}}}}
	case <-ctx.Done():
		return e, ctx.Err()
	}
	return e, nil
}

func TestWaitBudget(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		f := newScriptFixture()
		d := delayed{f, make(chan struct{})}
		b := &config.Bundle{Devices: []config.DeviceInstance{{ID: "meter", Enabled: true, ChannelID: "ch"}}, Channels: []config.Channel{{ID: "ch", Enabled: true}}, Templates: []config.DeviceTemplate{{Scripts: []config.Script{{ID: "await", Enabled: true, TimeoutMS: 50, Trigger: &config.ScriptTrigger{Mode: "on_interval", IntervalMS: 60000}, Source: `local r,e=control.await("query",{}); assert(not e); point.set("virtual",r.steps[1].read_fields.code)`}}}}}
		r, e := NewRunner(t.Context(), b, f, f, d, nil)
		if e != nil {
			t.Fatal(e)
		}
		for _, w := range r.workers {
			if e = w.enqueue(nil, nil, nil); e != nil {
				t.Fatal(e)
			}
		}
		receiveScript(t, f.execs)
		if cancel {
			r.Close()
			close(d.done)
			if len(f.writes) != 0 {
				t.Fatal("resumed after cancellation")
			}
			continue
		}
		time.Sleep(120 * time.Millisecond)
		close(d.done)
		if receiveScript(t, f.writes).value != float64(3) {
			t.Fatal("wrong response")
		}
		r.Close()
	}
}

func TestPersistentAPI(t *testing.T) {
	dir := t.TempDir()
	for _, source := range []string{
		`local x,e=state.load("x",7);assert(x==7 and e==nil);assert(state.save("x",8));assert(record.commit("fault",{code=3},{unique_key="a",checkpoint={seq=1}}))`,
		`assert(state.load("x")==8);assert(record.exists("fault","a"));local c=record.checkpoint("fault");assert(c.seq==1);local rows,next,e=record.query("fault",{});assert(rows[1].data.code==3 and next==nil and e==nil)`,
	} {
		db, e := storage.Open(dir)
		if e != nil {
			t.Fatal(e)
		}
		f := newScriptFixture()
		b := &config.Bundle{Devices: []config.DeviceInstance{{ID: "meter", Enabled: true, ChannelID: "ch"}}, Channels: []config.Channel{{ID: "ch", Enabled: true}}, Templates: []config.DeviceTemplate{{Scripts: []config.Script{{ID: "sync", Enabled: true, Trigger: &config.ScriptTrigger{Mode: "on_control"}, Source: source}}}}}
		r, e := NewRunner(t.Context(), b, f, f, f, nil, db)
		if e != nil {
			t.Fatal(e)
		}
		e = r.InvokeControl(t.Context(), "meter", "sync", nil)
		r.Close()
		db.Close()
		if e != nil {
			t.Fatal(e)
		}
	}
}

func TestPackageLoopBudget(t *testing.T) {
	f := newScriptFixture()
	b := &config.Bundle{Devices: []config.DeviceInstance{{ID: "meter", PackageVersion: "1.0.0", Enabled: true, ChannelID: "ch"}}, Channels: []config.Channel{{ID: "ch", Enabled: true}}, Templates: []config.DeviceTemplate{{Scripts: []config.Script{{ID: "loop", TimeoutMS: 2000, Enabled: true, Trigger: &config.ScriptTrigger{Mode: "on_control"}, Source: "for i=1,100001 do end"}}}}}
	r, e := NewRunner(t.Context(), b, f, f, f, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	if e = r.InvokeControl(t.Context(), "meter", "loop", nil); e == nil || !strings.Contains(e.Error(), "loop budget exceeded") {
		t.Fatal(e)
	}
}
