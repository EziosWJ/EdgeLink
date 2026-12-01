package storage

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/point"
)

func historyTestBundle() *config.Bundle {
	history := func(policy string) *config.History { return &config.History{Policy: policy} }
	periodic := &config.History{Policy: "periodic", IntervalMS: 1000}
	deadband := &config.History{Policy: "deadband", Deadband: json.RawMessage("0.5")}
	return &config.Bundle{
		Channels: []config.Channel{{ID: "ch", Enabled: true}},
		Templates: []config.DeviceTemplate{{
			ID: "tpl", Version: "1.0.0",
			Points: []config.Point{
				{ID: "p_all", DataType: "uint16", History: history("all")},
				{ID: "p_periodic", DataType: "uint16", History: periodic},
				{ID: "p_change", DataType: "uint16", History: history("on_change")},
				{ID: "p_deadband", DataType: "float64", History: deadband},
				{ID: "p_event", DataType: "uint16", History: history("on_event")},
				{ID: "p_none", DataType: "uint16", History: history("none")},
			},
		}},
		Devices: []config.DeviceInstance{{
			ID: "dev", Enabled: true, ChannelID: "ch", SlaveID: 1, TemplateID: "tpl", TemplateVersion: "1.0.0",
		}},
	}
}

func historyValue(pointID string, value any) point.PointValue {
	return point.PointValue{DeviceID: "dev", PointID: pointID, DataType: "uint16", EngValue: value, Quality: point.QualityGood}
}

func TestHistoryPoliciesSelectExactly(t *testing.T) {
	filter := newHistoryFilter(historyTestBundle())
	base := time.Unix(1_700_000_000, 0)

	// all: every good sample.
	for i := 0; i < 2; i++ {
		if !filter.accept(historyValue("p_all", uint16(i)), base.Add(time.Duration(i)*time.Millisecond)) {
			t.Fatalf("all sample %d was not selected", i)
		}
	}

	// periodic: first sample, then not before the interval.
	if !filter.accept(historyValue("p_periodic", 1), base) {
		t.Fatal("periodic first sample was not selected")
	}
	if filter.accept(historyValue("p_periodic", 1), base.Add(500*time.Millisecond)) {
		t.Fatal("periodic sample before the interval was selected")
	}
	if !filter.accept(historyValue("p_periodic", 1), base.Add(time.Second)) {
		t.Fatal("periodic sample at the interval was not selected")
	}

	// on_change: equal values are suppressed, changed values pass.
	if !filter.accept(historyValue("p_change", 1), base) {
		t.Fatal("on_change first sample was not selected")
	}
	if filter.accept(historyValue("p_change", 1), base.Add(time.Millisecond)) {
		t.Fatal("on_change equal value was selected")
	}
	if !filter.accept(historyValue("p_change", 2), base.Add(2*time.Millisecond)) {
		t.Fatal("on_change changed value was not selected")
	}

	// deadband: 0.4 is inside, 0.6 is outside the 0.5 band.
	if !filter.accept(historyValue("p_deadband", 1.0), base) {
		t.Fatal("deadband first sample was not selected")
	}
	if filter.accept(historyValue("p_deadband", 1.4), base.Add(time.Millisecond)) {
		t.Fatal("deadband sample inside the band was selected")
	}
	if !filter.accept(historyValue("p_deadband", 1.6), base.Add(2*time.Millisecond)) {
		t.Fatal("deadband sample outside the band was not selected")
	}

	// on_event is never automatic but accepts an explicit event.
	if filter.accept(historyValue("p_event", 1), base) || !filter.acceptEvent(historyValue("p_event", 1)) {
		t.Fatal("on_event policy bypassed its explicit trigger")
	}
	// none and bad quality never pass.
	if filter.accept(historyValue("p_none", 1), base) {
		t.Fatal("none policy wrote a row")
	}
	bad := historyValue("p_all", 3)
	bad.Quality = point.QualityBadComm
	if filter.accept(bad, base) {
		t.Fatal("non-good sample was selected")
	}
}

func TestHistoryOverrideReplacesTemplatePolicy(t *testing.T) {
	bundle := historyTestBundle()
	bundle.Devices[0].Overrides = &config.Overrides{
		PointHistory: map[string]config.History{"p_all": {Policy: "none"}},
	}
	filter := newHistoryFilter(bundle)
	if filter.accept(historyValue("p_all", 1), time.Now()) {
		t.Fatal("device override did not replace the template history policy")
	}
}

func TestHistoryWriterFlushesDrainsAndDegrades(t *testing.T) {
	store := openTestStorage(t)
	bus := event.NewBus(nil)
	t.Cleanup(bus.Close)
	writer, err := NewHistoryWriterWithOptions(t.Context(), historyTestBundle(), store, bus, nil,
		HistoryOptions{FlushSize: 2, FlushInterval: 10 * time.Millisecond, MaxBatch: 64})
	if err != nil {
		t.Fatal(err)
	}
	publish := func(value uint16) {
		bus.Publish(event.PointBatchEvent{SampledAt: time.Now(), Values: []point.PointValue{
			historyValue("p_all", value),
		}})
	}
	waitRows := func(want int) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for {
			var count int
			if err := store.read.QueryRow("SELECT COUNT(*) FROM point_history").Scan(&count); err != nil {
				t.Fatal(err)
			}
			if count == want {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("history rows = %d, want %d", count, want)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	publish(0)
	publish(1)
	publish(2)
	waitRows(3)

	store.SetDegraded(true)
	publish(9)
	time.Sleep(40 * time.Millisecond)
	var count int
	if err := store.read.QueryRow("SELECT COUNT(*) FROM point_history").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 3 {
		t.Fatalf("degraded storage wrote history: %d rows", count)
	}
	store.SetDegraded(false)
	publish(10)
	publish(11)
	writer.Close()
	waitRows(5)

	stats := store.Stats()
	if stats.HistoryWritten != 5 || stats.HistoryDropped == 0 || stats.Degraded {
		t.Fatalf("history stats = %+v", stats)
	}
	page, err := store.QueryHistory(context.Background(), HistoryQuery{DeviceID: "dev", PointID: "p_all", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 5 || page.Items[0].ValueText != "11" || page.Items[4].ValueText != "0" {
		t.Fatalf("stored history = %+v", page.Items)
	}
}

func TestHistoryRowPreserves64BitText(t *testing.T) {
	value := historyValue("p_all", uint64(9007199254740993))
	row := historyRow(value, time.UnixMilli(123))
	if row.ValueText != "9007199254740993" {
		t.Fatalf("value_text = %q", row.ValueText)
	}
	if row.ValueNum == nil || *row.ValueNum != float64(9007199254740993) {
		t.Fatalf("value_num = %v", row.ValueNum)
	}
}
