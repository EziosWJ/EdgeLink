package app

import (
	"encoding/json"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

func TestConcurrentPublishRejectsStaleDraftSnapshot(t *testing.T) {
	store, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	old := &config.Bundle{
		SchemaVersion: 1,
		Revision:      1,
		System:        config.System{HistoryMaxMB: 16, ForwardQueueMaxMB: 8},
	}
	payload, err := json.Marshal(old)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.EnsureFirstRevision(t.Context(), 1, payload, "initial", time.Now()); err != nil {
		t.Fatal(err)
	}
	rt, err := NewRuntime(t.Context(), old, nil, WithStorage(store))
	if err != nil {
		t.Fatal(err)
	}
	defer rt.Close()
	publisher := NewPublisher(rt, store, nil)
	service := NewConfigService(rt, store, publisher)
	if _, err := service.SaveDraft(t.Context(), 1, payload); err != nil {
		t.Fatal(err)
	}
	first, draft, err := service.loadDraftBundle(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	second := *first
	results := make(chan error, 2)
	for _, candidate := range []*config.Bundle{first, &second} {
		go func() {
			_, err := publisher.publish(t.Context(), candidate, "concurrent", &draft, false)
			results <- err
		}()
	}
	a, b := <-results, <-results
	if !((a == nil && errors.Is(b, storage.ErrRevisionConflict)) || (b == nil && errors.Is(a, storage.ErrRevisionConflict))) {
		t.Fatalf("concurrent publish results = %v, %v", a, b)
	}
	if current := rt.CurrentBundle().Revision; current != 2 {
		t.Fatalf("runtime revision = %d, want 2", current)
	}
}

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
