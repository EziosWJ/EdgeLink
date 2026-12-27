// Package api serves the EdgeLink v1 REST API.
package api

import (
	"context"
	"net/http"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/diagnostics"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/scheduler"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

// ForwardReporter exposes the forwarding queues to the metrics endpoint.
type ForwardReporter interface {
	Backlog() int64
	Evicted() uint64
}

type queries struct {
	bundle      func() *config.Bundle
	store       *point.Store
	scheduler   *scheduler.ChannelManager
	diagnostics *diagnostics.RingBuffer
	bus         *event.Bus
	version     string
	startedAt   time.Time
	storage     StorageService
	forward     ForwardReporter
}

// StorageService exposes persisted history, faults and storage health.
type StorageService interface {
	QueryHistory(context.Context, storage.HistoryQuery) (storage.HistoryPage, error)
	QueryFaults(context.Context, storage.FaultQuery) (storage.FaultPage, error)
	Degraded() bool
	Stats() storage.Stats
}

// Services groups the optional runtime integrations served by the REST API.
// BundleProvider, when set, is consulted for every request so that a
// hot-published configuration is reflected immediately.
type Services struct {
	Bundle         *config.Bundle
	BundleProvider func() *config.Bundle
	Store          *point.Store
	Scheduler      *scheduler.ChannelManager
	Diagnostics    *diagnostics.RingBuffer
	Bus            *event.Bus
	Version        string
	Controls       ControlService
	Storage        StorageService
	Config         ConfigService
	Diag           *DiagHandlers
	Forward        ForwardReporter
}

// NewHandler serves read-only queries for the lifetime of the active bundle.
func NewHandler(bundle *config.Bundle, store *point.Store, manager *scheduler.ChannelManager, ring *diagnostics.RingBuffer, bus *event.Bus, version string) http.Handler {
	return NewHandlerWithOptions(Services{
		Bundle: bundle, Store: store, Scheduler: manager, Diagnostics: ring, Bus: bus, Version: version,
	})
}

// NewHandlerWithControls serves query and control routes without persistence.
func NewHandlerWithControls(bundle *config.Bundle, store *point.Store, manager *scheduler.ChannelManager, ring *diagnostics.RingBuffer, bus *event.Bus, version string, controls ControlService) http.Handler {
	return NewHandlerWithOptions(Services{
		Bundle: bundle, Store: store, Scheduler: manager, Diagnostics: ring, Bus: bus,
		Version: version, Controls: controls,
	})
}

// NewHandlerWithServices additionally serves persisted history and faults.
func NewHandlerWithServices(bundle *config.Bundle, store *point.Store, manager *scheduler.ChannelManager, ring *diagnostics.RingBuffer, bus *event.Bus, version string, controls ControlService, persistence StorageService) http.Handler {
	return NewHandlerWithOptions(Services{
		Bundle: bundle, Store: store, Scheduler: manager, Diagnostics: ring, Bus: bus,
		Version: version, Controls: controls, Storage: persistence,
	})
}

// NewHandlerWithOptions serves the complete v1 API for the supplied services.
func NewHandlerWithOptions(services Services) http.Handler {
	provider := services.BundleProvider
	static := services.Bundle
	if static == nil {
		static = &config.Bundle{}
	}
	if provider == nil {
		provider = func() *config.Bundle { return static }
	}
	q := &queries{
		bundle: provider, store: services.Store, scheduler: services.Scheduler,
		diagnostics: services.Diagnostics, bus: services.Bus, version: services.Version,
		startedAt: time.Now(), storage: services.Storage, forward: services.Forward,
	}
	mux := http.NewServeMux()
	if reporter, ok := services.Forward.(interface{ ForwardingStatus() any }); ok {
		mux.HandleFunc("/api/v1/forwarding/status", requireMethod(http.MethodGet, func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, http.StatusOK, reporter.ForwardingStatus()) }))
	}
	for pattern, handler := range map[string]http.HandlerFunc{
		"/api/v1/health":                        q.health,
		"/api/v1/metrics":                       q.metrics,
		"/api/v1/points":                        q.points,
		"/api/v1/points/{device_id}/{point_id}": q.point,
		"/api/v1/devices/status":                q.deviceStatus,
		"/api/v1/diagnostics/frames":            q.frames,
	} {
		mux.HandleFunc(pattern, requireMethod(http.MethodGet, handler))
	}
	if services.Controls != nil {
		c := controlHandlers{service: services.Controls}
		mux.HandleFunc("/api/v1/controls/execute", requireMethod(http.MethodPost, c.execute))
		mux.HandleFunc("/api/v1/controls/{exec_id}", requireMethod(http.MethodGet, c.get))
		mux.HandleFunc("/api/v1/controls", requireMethod(http.MethodGet, c.list))
	}
	if services.Storage != nil {
		mux.HandleFunc("/api/v1/history", requireMethod(http.MethodGet, q.history))
		mux.HandleFunc("/api/v1/faults", requireMethod(http.MethodGet, q.faults))
	}
	if services.Config != nil {
		c := configHandlers{service: services.Config}
		mux.HandleFunc("/api/v1/config/active", requireMethod(http.MethodGet, c.active))
		mux.HandleFunc("/api/v1/config/draft", methodSwitch(map[string]http.HandlerFunc{
			http.MethodGet: c.getDraft,
			http.MethodPut: c.putDraft,
		}))
		mux.HandleFunc("/api/v1/config/draft/validate", requireMethod(http.MethodPost, c.validateDraft))
		mux.HandleFunc("/api/v1/config/draft/diff", requireMethod(http.MethodPost, c.diffDraft))
		mux.HandleFunc("/api/v1/config/publish", requireMethod(http.MethodPost, c.publish))
		mux.HandleFunc("/api/v1/config/revisions", requireMethod(http.MethodGet, c.revisions))
		mux.HandleFunc("/api/v1/config/revisions/{revision}", requireMethod(http.MethodGet, c.getRevision))
		mux.HandleFunc("/api/v1/config/rollback/{revision}", requireMethod(http.MethodPost, c.rollback))
		mux.HandleFunc("/api/v1/config/export", requireMethod(http.MethodGet, c.export))
		mux.HandleFunc("/api/v1/config/import", requireMethod(http.MethodPost, c.importBundle))
	}
	if services.Diag != nil {
		mux.HandleFunc("/api/v1/diagnostics/frames/stream", requireMethod(http.MethodGet, services.Diag.Stream))
		mux.HandleFunc("/api/v1/diagnostics/manual-tx", requireMethod(http.MethodPost, services.Diag.ManualTX))
		mux.HandleFunc("/api/v1/diagnostics/capture/start", requireMethod(http.MethodPost, services.Diag.CaptureStart))
		mux.HandleFunc("/api/v1/diagnostics/capture/stop", requireMethod(http.MethodPost, services.Diag.CaptureStop))
	}
	mux.HandleFunc("/", notFound)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Keep path-cleaning redirects from bypassing the JSON error format.
		if escapedPath := r.URL.EscapedPath(); path.Clean(escapedPath) != escapedPath {
			notFound(w, r)
			return
		}
		mux.ServeHTTP(w, r)
	})
}

func (q *queries) currentBundle() *config.Bundle {
	if bundle := q.bundle(); bundle != nil {
		return bundle
	}
	return &config.Bundle{}
}

func requireMethod(method string, handler http.HandlerFunc) http.HandlerFunc {
	allow := method
	if method == http.MethodGet {
		allow = "GET, HEAD"
	}
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != method && !(method == http.MethodGet && r.Method == http.MethodHead) {
			w.Header().Set("Allow", allow)
			writeError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
			return
		}
		handler(w, r)
	}
}

// methodSwitch serves multiple methods on one pattern, which http.ServeMux
// requires to be a single registration.
func methodSwitch(methods map[string]http.HandlerFunc) http.HandlerFunc {
	allow := make([]string, 0, len(methods))
	for method := range methods {
		allow = append(allow, method)
	}
	slices.Sort(allow)
	return func(w http.ResponseWriter, r *http.Request) {
		handler := methods[r.Method]
		if handler == nil {
			w.Header().Set("Allow", strings.Join(allow, ", "))
			writeError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method not allowed")
			return
		}
		handler(w, r)
	}
}

func notFound(w http.ResponseWriter, _ *http.Request) {
	writeError(w, http.StatusNotFound, "NOT_FOUND", "route not found")
}
