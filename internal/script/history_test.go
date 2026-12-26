package script

import (
	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/storage"
	"testing"
)

func TestMovingDirectory(t *testing.T) {
	db, e := storage.Open(t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	f := newScriptFixture()
	src := `
 local ids={"C","B","A"}
 local moved=false
 local adapter={
 directory=function() return ids end,
 read=function(i)
   if moved then ids={"E","D","C"};moved=false end
   return {name=ids[i]},ids[i]
 end}
 assert(history.sync("fault",adapter,2)==2)
 assert(history.sync("fault",adapter)==1)
 ids={"D","C","B"}
 moved=true
 assert(history.sync("fault",adapter)==2)
 assert(record.checkpoint("fault")=="E")
 ids={"H","G","F"}
 local n,e=history.sync("fault",adapter)
 assert(not n and e.code=="AnchorLost" and e.anchor=="E")
 assert(#record.query("fault",{})==5)
 `
	b := &config.Bundle{Devices: []config.DeviceInstance{{ID: "meter", Enabled: true, ChannelID: "ch"}}, Channels: []config.Channel{{ID: "ch", Enabled: true}}, Templates: []config.DeviceTemplate{{Scripts: []config.Script{{ID: "sync", Enabled: true, Trigger: &config.ScriptTrigger{Mode: "on_control"}, Source: src}}}}}
	r, e := NewRunner(t.Context(), b, f, f, f, nil, db)
	if e != nil {
		t.Fatal(e)
	}
	defer r.Close()
	if e = r.InvokeControl(t.Context(), "meter", "sync", nil); e != nil {
		t.Fatal(e)
	}
}
