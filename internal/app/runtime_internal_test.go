package app

import (
	"log/slog"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/storage"
)

func TestResolveChannelFaultClosesRecordedDisconnect(t *testing.T) {
	store, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	at := time.Now()
	if _, err := store.RecordFault(t.Context(), storage.FaultEvent{
		TSMS: at.UnixMilli(), EntityType: "channel", EntityID: "ch_tcp",
		EventType: "disconnected", Severity: "warn", Message: "connection lost",
	}); err != nil {
		t.Fatal(err)
	}
	runtime := &Runtime{
		Storage: store, logger: slog.Default(),
		lostChannels: map[string]struct{}{"ch_tcp": {}},
	}
	runtime.resolveChannelFault("ch_tcp", at.Add(time.Second))
	unresolved, err := store.QueryFaults(t.Context(), storage.FaultQuery{
		EntityType: "channel", EntityID: "ch_tcp", UnresolvedOnly: true,
	})
	if err != nil || len(unresolved.Items) != 0 {
		t.Fatalf("unresolved channel faults = %+v, %v", unresolved.Items, err)
	}
	all, err := store.QueryFaults(t.Context(), storage.FaultQuery{
		EntityType: "channel", EntityID: "ch_tcp",
	})
	if err != nil || len(all.Items) != 2 {
		t.Fatalf("channel fault history = %+v, %v", all.Items, err)
	}
	if all.Items[0].EventType != "recovered" || all.Items[0].ResolvedAt == nil ||
		all.Items[1].ResolvedAt == nil {
		t.Fatalf("channel recovery records = %+v", all.Items)
	}
	// A repeated success must not append another recovery record.
	runtime.resolveChannelFault("ch_tcp", at.Add(2*time.Second))
	all, err = store.QueryFaults(t.Context(), storage.FaultQuery{EntityType: "channel", EntityID: "ch_tcp"})
	if err != nil || len(all.Items) != 2 {
		t.Fatalf("repeated channel recovery = %+v, %v", all.Items, err)
	}
}
