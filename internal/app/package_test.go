package app_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/app"
	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

func TestPackageMigration(t *testing.T) {
	ctx := t.Context()
	a, _ := v03Slave(t, func(req []byte) []byte { return v03ReadReply(req, 11) })
	b, _ := v03Slave(t, func(req []byte) []byte { return v03ReadReply(req, 22) })
	db, e := storage.Open(t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	bundle := func(version string) *config.Bundle {
		x := v06Bundle(a, b)
		x.Revision = 1
		d := &x.Devices[0]
		d.PackageVersion = version
		d.StateVersion = 1
		d.TemplateID = "tpl_package"
		tmpl := x.Templates[0]
		tmpl.ID = d.TemplateID
		source := `assert(state.save("version",1))`
		if version == "2.0.0" {
			d.StateVersion = 2
			d.StateRenames = []config.StateRename{{Script: "sync", From: "old", To: "new"}, {Script: "sync", From: "one", To: "taken"}}
			source = `assert(state.save("version",2))`
		}
		tmpl.Scripts = []config.Script{{ID: "sync", Enabled: true, Trigger: &config.ScriptTrigger{Mode: "on_control"}, Source: source}}
		x.Templates = append(x.Templates, tmpl)
		return x
	}
	old := bundle("1.0.0")
	payload, _ := json.Marshal(old)
	if _, _, e = db.EnsureFirstRevision(ctx, 1, payload, "initial", time.Now()); e != nil {
		t.Fatal(e)
	}
	rt, e := app.NewRuntime(ctx, old, nil, app.WithStorage(db))
	if e != nil {
		t.Fatal(e)
	}
	defer rt.Close()
	v06AwaitGood(t, rt, "dev_b")
	before, _ := rt.Scheduler.ChannelStats("ch_b")
	scope := storage.Scope{Device: "dev_a", Script: "sync"}
	for _, k := range []string{"old", "one", "taken"} {
		if e = db.SaveState(ctx, scope, k, 3); e != nil {
			t.Fatal(e)
		}
	}
	publisher := app.NewPublisher(rt, db, nil)
	next := bundle("2.0.0")
	if _, e = publisher.Publish(ctx, next, "synthetic conflict"); e == nil {
		t.Fatal("migration collision accepted")
	}
	check := func(key string, n float64) {
		t.Helper()
		if v, ok, err := db.State(ctx, scope, key, false); err != nil || !ok || v != n {
			t.Fatal(key, v, ok, err)
		}
	}
	check("old", 3)
	if e = rt.Scripts.InvokeControl(ctx, "dev_a", "sync", nil); e != nil {
		t.Fatal(e)
	}
	check("version", 1)
	next.Devices[0].StateRenames[1].To = "free"
	result, e := publisher.Publish(ctx, next, "synthetic upgrade")
	if e != nil {
		t.Fatal(e)
	}
	if len(result.Summary.RestartedChannels) != 0 {
		t.Fatal(result)
	}
	check("new", 3)
	if e = rt.Scripts.InvokeControl(ctx, "dev_a", "sync", nil); e != nil {
		t.Fatal(e)
	}
	check("version", 2)
	deadline := time.Now().Add(time.Second)
	for {
		after, _ := rt.Scheduler.ChannelStats("ch_b")
		if after.Transactions > before.Transactions {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("unrelated acquisition stalled")
		}
		time.Sleep(time.Millisecond)
	}
}
