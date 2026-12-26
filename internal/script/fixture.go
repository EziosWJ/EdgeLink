package script

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

// Fixture drives an isolated Runner synchronously, without timers or bus
// subscriptions. Each test owns its clock, point store and control executor.
type Fixture struct{ r *Runner }

func NewFixture(ctx context.Context, b config.Bundle, points PointReader, rt Runtime, controls ControlExecutor, db *storage.Storage) (*Fixture, error) {
	if len(b.Devices) != 1 || len(b.Channels) != 1 {
		return nil, fmt.Errorf("expected a single device fixture")
	}
	b.Devices[0].Enabled = true
	b.Channels[0].Enabled = true
	r, err := prepare(ctx, &b, points, rt, controls, slog.New(slog.NewTextHandler(io.Discard, nil)), db)
	if err != nil {
		return nil, err
	}
	return &Fixture{r}, nil
}
func (f *Fixture) Close() {
	f.r.cancel()
	for _, w := range f.r.workers {
		w.lua.Close()
	}
}
func (f *Fixture) Run(device, id string, now time.Time) error {
	w := f.r.workers[event.ScriptOrigin{DeviceID: device, ScriptID: id}]
	if w == nil {
		return ErrUnknownScript
	}
	w.now = func() time.Time { return now }
	return w.invoke(nil, nil)
}
