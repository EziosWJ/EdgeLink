package script

import (
	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/storage"
	"testing"
	"time"
)

func TestCalendarRecovery(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 2; i++ {
		db, e := storage.Open(dir)
		if e != nil {
			t.Fatal(e)
		}
		f := newScriptFixture()
		src := `
 local function inspect() point.get("missing"); assert(point.set("virtual",1)) end
 schedule.daily("08:00",inspect,{timezone="Asia/Shanghai",id="day",missed="run_once"})
 schedule.every(3600000,inspect,{id="hour",missed="skip"})
 `
		b := &config.Bundle{Devices: []config.DeviceInstance{{ID: "meter", Enabled: true, ChannelID: "ch"}}, Channels: []config.Channel{{ID: "ch", Enabled: true}}, Templates: []config.DeviceTemplate{{Scripts: []config.Script{{ID: "check", Enabled: true, Trigger: &config.ScriptTrigger{Mode: "on_interval", IntervalMS: 60000}, Source: src}}}}}
		r, e := NewRunner(t.Context(), b, f, f, f, nil, db)
		if e != nil {
			t.Fatal(e)
		}
		for _, w := range r.workers {
			w.initializing = true
			if e = w.resume(w.chunk, nil); e != nil {
				t.Fatal(e)
			}
			w.initializing = false
			if i == 1 {
				now = now.AddDate(0, 0, 40).Add(2 * time.Minute)
			}
			for j := 0; j < 2; j++ {
				if e = w.runPlans(now); e != nil {
					t.Fatal(e)
				}
			}
		}
		r.Close()
		rows, _, e := db.Records(t.Context(), "meter", "inspection/check/day", storage.RecordFilter{})
		if e != nil {
			t.Fatal(e)
		}
		last := rows[len(rows)-1].(map[string]any)["data"].(map[string]any)
		if len(f.writes) != 2-i || len(rows) != i+1 || last["status"] != "invalid" {
			t.Fatal(last)
		}
		t.Logf("restart=%d callbacks=%d plans=%d", i, len(f.writes), len(rows))
		db.Close()
	}
}
