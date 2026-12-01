package event_test

import (
	"bytes"
	"context"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/point"
)

func TestRulePulseKeepsAllEdges(t *testing.T) {
	bus := event.NewBus(nil)
	defer bus.Close()
	rules := bus.SubscribeRules(t.Context())

	for i, value := range []int{0, 1, 0} {
		bus.Publish(event.PointBatchEvent{DeviceID: "dev_meter", TaskID: "task_read", Values: []point.PointValue{
			{DeviceID: "dev_meter", PointID: "pt_pulse", EngValue: value, Revision: uint64(i + 1)},
			{DeviceID: "dev_meter", PointID: "pt_batch", EngValue: i},
		}})
	}
	for i, want := range []int{0, 1, 0} {
		batch := receiveBatch(t, rules)
		if batch.TaskID != "task_read" || len(batch.Values) != 2 || batch.Values[0].EngValue != want ||
			batch.Values[0].Revision != uint64(i+1) || batch.Values[1].EngValue != i {
			t.Fatalf("edge %d: %+v", i, batch)
		}
	}
	if got := bus.Metrics().DroppedRuleEvents; got != 0 {
		t.Fatalf("dropped %d pulse deliveries", got)
	}
}

func TestSlowConsumersOverflowAndIsolation(t *testing.T) {
	var warnings bytes.Buffer
	bus := event.NewBus(slog.New(slog.NewTextHandler(&warnings, nil)))
	defer bus.Close()
	rules := bus.SubscribeRules(t.Context())
	snapshots := bus.SubscribeSnapshots(t.Context())
	if cap(rules) != 1024 {
		t.Fatalf("rule capacity = %d, want 1024", cap(rules))
	}
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		for i := 0; i < event.RuleCapacity+5; i++ {
			batch := snapshotBatch(i)
			if i == 0 {
				batch.Values = append(batch.Values, point.PointValue{DeviceID: "dev_other", PointID: "pt_read", EngValue: 42})
			}
			bus.Publish(batch)
		}
	}()
	awaitDone(t, finished, "publisher blocked on unread subscribers")

	fast := bus.SubscribeRules(t.Context())
	last := event.RuleCapacity + 5
	input := snapshotBatch(last)
	bus.Publish(input)
	input.Values[0].EngValue = -1
	if got := receiveBatch(t, fast).Values[0].EngValue; got != last {
		t.Fatalf("independent subscriber got %v, want %d", got, last)
	}
	if got := bus.Metrics().DroppedRuleEvents; got != 6 {
		t.Fatalf("dropped %d rule deliveries, want 6", got)
	}

	seenOther := false
	seenUpdates := 0
	previous := -1
	for previous != last {
		for _, v := range receiveBatch(t, snapshots).Values {
			if v.DeviceID == "dev_other" {
				if v.EngValue != 42 || seenOther {
					t.Fatalf("unrelated point duplicated or modified: %+v", v)
				}
				seenOther = true
				continue
			}
			current, ok := v.EngValue.(int)
			if !ok || current <= previous {
				t.Fatalf("snapshot regressed from %d: %+v", previous, v)
			}
			previous = current
			seenUpdates++
		}
	}
	if !seenOther {
		t.Fatal("snapshot overflow discarded an unrelated point with the same point ID")
	}

	if seenUpdates >= event.SnapshotCapacity {
		t.Fatalf("snapshot subscription retained %d updates for the same point after overflow", seenUpdates)
	}

	bus.Close()
	i := 0
	for batch := range rules {
		if got := batch.Values[0].EngValue; got != i {
			t.Fatalf("rule delivery %d = %v", i, got)
		}
		i++
	}
	if i != event.RuleCapacity {
		t.Fatalf("queued rule deliveries = %d, want %d", i, event.RuleCapacity)
	}
	if !strings.Contains(warnings.String(), "rule subscriber queue full") {
		t.Fatalf("no rule overflow warning: %q", warnings.String())
	}
	assertClosed(t, snapshots)
	assertClosed(t, fast)
}

func TestSnapshotOverflowCapsUnrelatedBatches(t *testing.T) {
	bus := event.NewBus(nil)
	defer bus.Close()
	snapshots := bus.SubscribeSnapshots(t.Context())
	for i := 0; i <= 512; i++ {
		batch := snapshotBatch(i)
		batch.Values[0].PointID += strconv.Itoa(i)
		bus.Publish(batch)
	}
	previous := -1
	for i := 0; i < 512; i++ {
		v := receiveBatch(t, snapshots).Values[0].EngValue.(int)
		if v <= previous {
			t.Fatalf("snapshot regressed from %d to %d", previous, v)
		}
		previous = v
	}
	if previous != 512 {
		t.Fatalf("newest buffered snapshot = %d, want 512", previous)
	}
}

func TestBusClosesPendingSnapshotsAndCanceledSubscriptions(t *testing.T) {
	bus := event.NewBus(nil)
	defer bus.Close()
	ctx, cancel := context.WithCancel(t.Context())
	rules := bus.SubscribeRules(ctx)
	snapshots := bus.SubscribeSnapshots(ctx)
	cancel()
	assertClosed(t, rules)
	assertClosed(t, snapshots)
	assertClosed(t, bus.SubscribeRules(ctx))
	assertClosed(t, bus.SubscribeSnapshots(ctx))

	rules = bus.SubscribeRules(t.Context())
	snapshots = bus.SubscribeSnapshots(t.Context())
	bus.Publish(snapshotBatch(1))
	finished := make(chan struct{})
	go func() {
		bus.Close()
		close(finished)
	}()
	awaitDone(t, finished, "bus close blocked on unread snapshots")
	if got := receiveBatch(t, rules).Values[0].EngValue; got != 1 {
		t.Fatalf("buffered delivery after close = %v", got)
	}
	assertClosed(t, rules)
	assertClosed(t, snapshots)
	assertClosed(t, bus.SubscribeRules(t.Context()))
	assertClosed(t, bus.SubscribeSnapshots(t.Context()))
	bus.Publish(snapshotBatch(2))
}

func snapshotBatch(value int) event.PointBatchEvent {
	return event.PointBatchEvent{Values: []point.PointValue{
		{DeviceID: "dev_meter", PointID: "pt_read", EngValue: value},
	}}
}

func receiveBatch(t *testing.T, events <-chan event.PointBatchEvent) event.PointBatchEvent {
	t.Helper()
	select {
	case batch, ok := <-events:
		if !ok {
			t.Fatal("subscription closed before delivery")
		}
		return batch
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for delivery")
		return event.PointBatchEvent{}
	}
}

func assertClosed(t *testing.T, events <-chan event.PointBatchEvent) {
	t.Helper()
	select {
	case batch, ok := <-events:
		if ok {
			t.Fatalf("expected a closed subscription, received %+v", batch)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("subscription stayed open")
	}
}

func awaitDone(t *testing.T, done <-chan struct{}, failure string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal(failure)
	}
}
