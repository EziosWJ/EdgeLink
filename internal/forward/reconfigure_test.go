package forward

import (
	"testing"

	"github.com/EziosWJ/EdgeLink/internal/config"
)

func TestManagerReconfigureKeepsUnaffectedTargets(t *testing.T) {
	a := testTarget("fwd_a", nil)
	b := testTarget("fwd_b", nil)
	manager, registry, _, _ := newTestManager(t, []config.ForwardTarget{a, b}, nil)
	manager.mu.RLock()
	beforeA, beforeB := manager.workers[0], manager.workers[1]
	manager.mu.RUnlock()
	adapterA, adapterB := registry.get(t, "fwd_a"), registry.get(t, "fwd_b")

	changedB := testTarget("fwd_b", func(target *config.ForwardTarget) {
		target.Queue.RetryMinMS = 5
	})
	bundle := testBundle(changedB, testTarget("fwd_a", nil))
	if err := manager.Reconfigure(bundle, nil, false); err != nil {
		t.Fatal(err)
	}
	manager.mu.RLock()
	workers := append([]*targetWorker(nil), manager.workers...)
	manager.mu.RUnlock()
	if len(workers) != 2 {
		t.Fatalf("workers after reconfigure = %d", len(workers))
	}
	if workers[0] != beforeA {
		t.Fatal("unchanged target was restarted")
	}
	if workers[1] == beforeB {
		t.Fatal("changed target kept its old worker")
	}
	adapterA.mu.Lock()
	closedA := adapterA.closed
	adapterA.mu.Unlock()
	adapterB.mu.Lock()
	closedB := adapterB.closed
	adapterB.mu.Unlock()
	if closedA || !closedB {
		t.Fatalf("adapter close state: a=%t b=%t", closedA, closedB)
	}

	// A construction error for a changed target must not disturb the kept one.
	broken := testTarget("fwd_b", func(target *config.ForwardTarget) {
		target.TransformScriptID = "missing"
	})
	err := manager.Reconfigure(testBundle(testTarget("fwd_a", nil), broken), nil, false)
	if err == nil {
		t.Fatal("reconfigure accepted a target without a transformer")
	}
	manager.mu.RLock()
	remaining := append([]*targetWorker(nil), manager.workers...)
	manager.mu.RUnlock()
	if len(remaining) != 1 || remaining[0] != beforeA {
		t.Fatalf("kept workers after failed reconfigure = %d", len(remaining))
	}

	// Force recreates every target.
	if err := manager.Reconfigure(testBundle(testTarget("fwd_a", nil), testTarget("fwd_b", nil)), nil, true); err != nil {
		t.Fatal(err)
	}
	manager.mu.RLock()
	forced := append([]*targetWorker(nil), manager.workers...)
	manager.mu.RUnlock()
	if len(forced) != 2 || forced[0] == beforeA {
		t.Fatal("force did not recreate all targets")
	}
	if err := manager.Reconfigure(testBundle(), nil, false); err != nil {
		t.Fatal(err)
	}
	manager.mu.RLock()
	remaining = append([]*targetWorker(nil), manager.workers...)
	manager.mu.RUnlock()
	if len(remaining) != 0 {
		t.Fatalf("disabled targets left %d workers", len(remaining))
	}
	if err := manager.Reconfigure(nil, nil, false); err == nil {
		t.Fatal("nil bundle accepted")
	}
}
