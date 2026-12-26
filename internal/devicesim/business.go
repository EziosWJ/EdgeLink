package devicesim

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/control"
	"github.com/EziosWJ/EdgeLink/internal/devicepackage"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/script"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

type business struct {
	dir     string
	db      *storage.Storage
	vm      *script.Fixture
	tpl     config.DeviceTemplate
	samples map[string]point.PointValue
	out     *Result
	send    func(request) error
	last    control.Execution
	failed  error
	seq     int
	now     time.Time
}

func newBusiness(ctx context.Context, p *devicepackage.Package, out *Result, send func(request) error) (*business, error) {
	dir, err := os.MkdirTemp("", "edgelink-scenario-")
	if err != nil {
		return nil, err
	}
	db, err := storage.Open(dir)
	if err != nil {
		os.RemoveAll(dir)
		return nil, err
	}
	b := p.Draft()
	h := &business{dir: dir, db: db, tpl: b.Templates[0], samples: map[string]point.PointValue{}, out: out, send: send, now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	h.vm, err = script.NewFixture(ctx, b, h, h, h, db)
	if err != nil {
		h.close()
		return nil, err
	}
	return h, nil
}
func (h *business) close() {
	if h.vm != nil {
		h.vm.Close()
	}
	h.db.Close()
	os.RemoveAll(h.dir)
}
func (h *business) Get(device, id string) (point.PointValue, bool) {
	v, ok := h.samples[id]
	return v, ok && device == "draft_device"
}
func (h *business) SubscribeRules(context.Context) ([]point.PointValue, <-chan event.PointBatchEvent) {
	return nil, nil
}
func (h *business) TriggerTask(context.Context, string, string) error {
	return fmt.Errorf("use a read action")
}
func (h *business) SetTaskEnabled(string, string, bool) error {
	return fmt.Errorf("task configuration is fixed")
}
func (h *business) SetScriptVirtualPoint(_ context.Context, device, id string, v any, _ []event.ScriptOrigin) error {
	for _, pt := range h.tpl.VirtualPoints {
		if device == "draft_device" && pt.ID == id {
			h.out.Fields[id] = v
			return nil
		}
	}
	return fmt.Errorf("undeclared virtual point %s", id)
}
func (h *business) Execute(ctx context.Context, r control.ExecuteRequest) (control.Execution, error) {
	e, err := h.execute(ctx, r)
	if err != nil {
		h.failed = err
	}
	return e, err
}
func (h *business) execute(ctx context.Context, r control.ExecuteRequest) (control.Execution, error) {
	h.seq++
	e := control.Execution{ExecID: fmt.Sprint(h.seq), DeviceID: r.DeviceID, ControlTemplateID: r.ControlTemplateID, Source: r.Source}
	for _, c := range h.tpl.ControlTemplates {
		if r.DeviceID != "draft_device" || c.ID != r.ControlTemplateID {
			continue
		}
		if len(c.Preconditions) != 0 || len(c.CleanupSteps) != 0 || c.ScriptID != "" {
			return e, fmt.Errorf("unsupported offline sequence %s", c.ID)
		}
		reqs, err := control.PreviewSteps(c, r.Params, 10)
		if err != nil {
			return e, err
		}
		for i, req := range reqs {
			if ctx.Err() != nil {
				return e, ctx.Err()
			}
			s := c.Steps[i]
			if err = h.send(request{req, s.ReadFields}); err != nil {
				return e, err
			}
			result := control.StepResult{StepID: s.ID, Status: control.StatusSucceeded}
			for _, pt := range s.ReadFields {
				result.ReadFields = append(result.ReadFields, control.ReadFieldResult{ID: pt.ID, Value: h.out.Fields[pt.ID]})
			}
			e.Steps = append(e.Steps, result)
		}
		e.Status = control.StatusSucceeded
		h.last = e
		return e, nil
	}
	return e, control.ErrInvalidControl
}
func (h *business) Wait(ctx context.Context, id string) (control.Execution, error) {
	if id != h.last.ExecID {
		return control.Execution{}, fmt.Errorf("unknown execution")
	}
	return h.last, ctx.Err()
}
func (h *business) run(id string) error {
	err := h.vm.Run("draft_device", id, h.now)
	if h.failed != nil {
		return h.failed
	}
	return err
}
func (h *business) observe(pts []config.Point) error {
	changed := map[string]bool{}
	for _, pt := range pts {
		if pt.TaskID == "" {
			continue
		}
		v := h.out.Fields[pt.ID]
		old, ok := h.samples[pt.ID]
		changed[pt.ID] = !ok || fmt.Sprint(old.EngValue) != fmt.Sprint(v)
		h.samples[pt.ID] = point.PointValue{DeviceID: "draft_device", PointID: pt.ID, Quality: point.QualityGood, EngValue: v, SampledAt: h.now}
	}
	for _, s := range h.tpl.Scripts {
		if !s.Enabled || s.Trigger == nil || s.Trigger.Mode != "on_point_change" {
			continue
		}
		for _, id := range s.Trigger.Points {
			if changed[id] {
				if err := h.run(s.ID); err != nil {
					return err
				}
				break
			}
		}
	}
	return nil
}
func (h *business) measure(ctx context.Context, key string) error {
	parts := strings.Split(key, ":")
	if len(parts) == 2 && parts[0] == "records" {
		rows, next, e := h.db.Records(ctx, "draft_device", parts[1], storage.RecordFilter{Limit: 100})
		if e != nil {
			return e
		}
		if next != 0 {
			return fmt.Errorf("assertion exceeds 100 rows")
		}
		h.out.Fields[key] = float64(len(rows))
	}
	if len(parts) == 3 && parts[0] == "checkpoint" {
		v, ok, e := h.db.State(ctx, storage.Scope{Device: "draft_device", Script: parts[1]}, parts[2], true)
		if e != nil {
			return e
		}
		if ok {
			n, e := strconv.ParseFloat(fmt.Sprint(v), 64)
			if e != nil {
				return e
			}
			h.out.Fields[key] = n
		}
	}
	return nil
}
