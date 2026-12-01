// Package api serves the EdgeLink v1 REST API.
package api

import (
	"context"
	"net/http"
	"path"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/diagnostics"
	"github.com/EziosWJ/EdgeLink/internal/event"
	"github.com/EziosWJ/EdgeLink/internal/point"
	"github.com/EziosWJ/EdgeLink/internal/scheduler"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

type queries struct {
	bundle      *config.Bundle
	store       *point.Store
	scheduler   *scheduler.ChannelManager
	diagnostics *diagnostics.RingBuffer
	bus         *event.Bus
	version     string
	startedAt   time.Time
	storage     StorageService
}

// StorageService exposes persisted history, faults and storage health.
type StorageService interface {
	QueryHistory(context.Context, storage.HistoryQuery) (storage.HistoryPage, error)
	QueryFaults(context.Context, storage.FaultQuery) (storage.FaultPage, error)
	Degraded() bool
	Stats() storage.Stats
}

// NewHandler serves read-only queries for the lifetime of the active bundle.
func NewHandler(bundle *config.Bundle, store *point.Store, manager *scheduler.ChannelManager, ring *diagnostics.RingBuffer, bus *event.Bus, version string) http.Handler {
	return NewHandlerWithServices(bundle, store, manager, ring, bus, version, nil, nil)
}

// NewHandlerWithControls serves query and control routes without persistence.
func NewHandlerWithControls(bundle *config.Bundle, store *point.Store, manager *scheduler.ChannelManager, ring *diagnostics.RingBuffer, bus *event.Bus, version string, controls ControlService) http.Handler {
	return NewHandlerWithServices(bundle, store, manager, ring, bus, version, controls, nil)
}

// NewHandlerWithServices additionally serves persisted history and faults.
func NewHandlerWithServices(bundle *config.Bundle, store *point.Store, manager *scheduler.ChannelManager, ring *diagnostics.RingBuffer, bus *event.Bus, version string, controls ControlService, persistence StorageService) http.Handler {
	q := &queries{bundle: bundle, store: store, scheduler: manager, diagnostics: ring, bus: bus, version: version, startedAt: time.Now(), storage: persistence}
	mux := http.NewServeMux()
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
	if controls != nil {
		c := controlHandlers{service: controls}
		mux.HandleFunc("/api/v1/controls/execute", requireMethod(http.MethodPost, c.execute))
		mux.HandleFunc("/api/v1/controls/{exec_id}", requireMethod(http.MethodGet, c.get))
		mux.HandleFunc("/api/v1/controls", requireMethod(http.MethodGet, c.list))
	}
	if persistence != nil {
		mux.HandleFunc("/api/v1/history", requireMethod(http.MethodGet, q.history))
		mux.HandleFunc("/api/v1/faults", requireMethod(http.MethodGet, q.faults))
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

func notFound(w http.ResponseWriter, _ *http.Request) {
	writeError(w, http.StatusNotFound, "NOT_FOUND", "route not found")
}
