package script

import (
	"context"
	"log/slog"
	"reflect"
	"sync"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

// Group maintains independently replaceable runners for package devices.
// Legacy devices retain a shared runner and cross-device task references.
type Group struct {
	mu          sync.RWMutex
	live        map[string]*Runner
	definitions map[string]*config.Bundle
	build       func(*config.Bundle) (*Runner, error)
}

func NewGroup(ctx context.Context, points PointReader, runtime Runtime, controls ControlExecutor, logger *slog.Logger, db *storage.Storage) *Group {
	return &Group{build: func(b *config.Bundle) (*Runner, error) { return prepare(ctx, b, points, runtime, controls, logger, db) }}
}

func scopes(b *config.Bundle) map[string]*config.Bundle {
	legacy := &config.Bundle{Scripts: b.Scripts, Channels: b.Channels}
	out := map[string]*config.Bundle{"": legacy}
	for _, d := range b.Devices {
		scope := legacy
		if d.PackageVersion != "" {
			scope = &config.Bundle{}
			for _, ch := range b.Channels {
				if ch.ID == d.ChannelID {
					scope.Channels = []config.Channel{ch}
					break
				}
			}
			out[d.ID] = scope
		}
		scope.Devices = append(scope.Devices, d)
		for _, t := range b.Templates {
			if t.ID == d.TemplateID && t.Version == d.TemplateVersion {
				scope.Templates = append(scope.Templates, t)
				break
			}
		}
	}
	return out
}

// Stage compiles candidates before holding old runners. A failed activation
// releases those same VMs, including their local state, without rerunning init.
// The runtime serializes updates and shutdown via its apply lock.
func (g *Group) Stage(ctx context.Context, b *config.Bundle) (func(bool), error) {
	defs := scopes(b)
	next := map[string]*Runner{}
	var held, fresh []*Runner
	finish := func(commit bool) {
		if commit {
			g.mu.Lock()
			g.live, g.definitions = next, defs
			g.mu.Unlock()
			for _, r := range held {
				r.cancel()
			}
		}
		for _, r := range held {
			r.gate.Unlock()
			if commit {
				r.Close()
			}
		}
		for _, r := range fresh {
			if commit {
				r.start()
			} else {
				r.cancel()
				for _, w := range r.workers {
					w.lua.Close()
				}
			}
		}
	}
	for id, def := range defs {
		if reflect.DeepEqual(def, g.definitions[id]) {
			next[id] = g.live[id]
			continue
		}
		r, err := g.build(def)
		if err != nil {
			finish(false)
			return nil, err
		}
		fresh = append(fresh, r)
		next[id] = r
	}
	timeout, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	for id, r := range g.live {
		if next[id] == r {
			continue
		}
		for !r.gate.TryLock() {
			select {
			case <-timeout.Done():
				finish(false)
				return nil, timeout.Err()
			case <-time.After(5 * time.Millisecond):
			}
		}
		held = append(held, r)
	}
	return finish, nil
}
func (g *Group) lookup(id string) *Runner {
	g.mu.RLock()
	defer g.mu.RUnlock()
	if r := g.live[id]; r != nil {
		return r
	}
	return g.live[""]
}
func (g *Group) TriggerControl(device, id string) error {
	return g.lookup(device).TriggerControl(device, id)
}
func (g *Group) InvokeControl(ctx context.Context, device, id string, params map[string]any) error {
	return g.lookup(device).InvokeControl(ctx, device, id, params)
}
func (g *Group) Metrics() Metrics {
	g.mu.RLock()
	defer g.mu.RUnlock()
	var m Metrics
	for _, r := range g.live {
		m.DroppedTotal += r.Metrics().DroppedTotal
	}
	return m
}
func (g *Group) Close() {
	for _, r := range g.live {
		r.Close()
	}
}
