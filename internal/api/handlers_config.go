package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

// ConfigService owns the draft/revision lifecycle and the unified publisher.
type ConfigService interface {
	// Active returns the running bundle with its active revision.
	Active(context.Context) (*config.Bundle, error)
	// GetDraft reports whether an editable draft currently exists.
	GetDraft(context.Context) (DraftView, bool, error)
	// SaveDraft stores a draft against baseRevision with optimistic locking.
	SaveDraft(context.Context, int64, json.RawMessage) (DraftView, error)
	ValidateDraft(context.Context) (ValidationView, error)
	DiffDraft(context.Context) (config.Plan, error)
	Publish(context.Context, string) (PublishView, error)
	Rollback(context.Context, int64) (PublishView, error)
	ListRevisions(context.Context, int, int64) (RevisionPage, error)
	GetRevision(context.Context, int64) (RevisionDetailView, error)
	Export(context.Context, bool) ([]byte, error)
	Import(context.Context, json.RawMessage) (DraftView, error)
}

// DraftView is the REST representation of the editable configuration draft.
type DraftView struct {
	SchemaVersion int             `json:"schema_version"`
	BaseRevision  int64           `json:"base_revision"`
	UpdatedAt     time.Time       `json:"updated_at"`
	Config        json.RawMessage `json:"config"`
}

// ValidationView is the result of a full static validation of the draft.
type ValidationView struct {
	Valid    bool           `json:"valid"`
	Errors   []config.Issue `json:"errors"`
	Warnings []config.Issue `json:"warnings"`
}

// ApplySummary reports what a publish or rollback changed at runtime.
type ApplySummary struct {
	RestartedChannels     []string `json:"restarted_channels"`
	RemovedChannels       []string `json:"removed_channels"`
	AddedChannels         []string `json:"added_channels"`
	ForwardTargets        []string `json:"forward_targets_changed"`
	RulesChanged          bool     `json:"rules_changed"`
	ScriptsChanged        bool     `json:"scripts_changed"`
	ModbusRTUSlaveChanged bool     `json:"modbus_rtu_slave_changed"`
	OPCUAServerChanged    bool     `json:"opcua_server_changed"`
	ModbusSlaveChanged    bool     `json:"modbus_slave_changed"`
}

// PublishView describes a completed publication.
type PublishView struct {
	Revision int64        `json:"revision"`
	Status   string       `json:"status"`
	Comment  string       `json:"comment,omitempty"`
	Summary  ApplySummary `json:"apply_summary"`
}

// RevisionView is a configuration revision summary without its payload.
type RevisionView struct {
	Revision      int64     `json:"revision"`
	SchemaVersion int       `json:"schema_version"`
	Status        string    `json:"status"`
	Comment       string    `json:"comment"`
	CreatedAt     time.Time `json:"created_at"`
}

// RevisionPage is a cursor page of configuration revisions.
type RevisionPage struct {
	Items      []RevisionView `json:"items"`
	NextCursor string         `json:"next_cursor"`
	HasMore    bool           `json:"has_more"`
}

// RevisionDetailView is one revision together with its stored bundle. It is
// read-only and lets management clients inspect or diff a historical version.
type RevisionDetailView struct {
	Revision      int64           `json:"revision"`
	SchemaVersion int             `json:"schema_version"`
	Status        string          `json:"status"`
	Comment       string          `json:"comment"`
	CreatedAt     time.Time       `json:"created_at"`
	Payload       json.RawMessage `json:"payload"`
}

var (
	// ErrConfigNotFound is returned when the requested draft or revision is absent.
	ErrConfigNotFound = errors.New("configuration not found")
	// ErrConfigInvalid reports a failed publish gate; the payload is a ValidationView.
	ErrConfigInvalid = errors.New("configuration validation failed")
	// ErrPublishBlocked reports in-flight controls preventing a hot update.
	ErrPublishBlocked = errors.New("publication blocked by in-flight control")
	// ErrConfigStorage marks persistent configuration storage failures.
	ErrConfigStorage = errors.New("configuration storage unavailable")
)

// ValidationError carries the structured issues of a rejected bundle.
type ValidationError struct {
	View ValidationView
}

func (e *ValidationError) Error() string { return ErrConfigInvalid.Error() }
func (e *ValidationError) Unwrap() error { return ErrConfigInvalid }

type configHandlers struct {
	service ConfigService
}

func (h configHandlers) active(w http.ResponseWriter, r *http.Request) {
	bundle, err := h.service.Active(r.Context())
	if err != nil {
		writeConfigError(w, err, nil)
		return
	}
	writeJSON(w, http.StatusOK, bundle)
}

func (h configHandlers) getDraft(w http.ResponseWriter, r *http.Request) {
	draft, found, err := h.service.GetDraft(r.Context())
	if err != nil {
		writeConfigError(w, err, nil)
		return
	}
	if !found {
		writeError(w, http.StatusNotFound, "NOT_FOUND", "no configuration draft exists")
		return
	}
	writeJSON(w, http.StatusOK, draft)
}

func (h configHandlers) putDraft(w http.ResponseWriter, r *http.Request) {
	var body struct {
		BaseRevision *int64          `json:"base_revision"`
		Payload      json.RawMessage `json:"payload"`
		Config       json.RawMessage `json:"config"`
		Bundle       json.RawMessage `json:"bundle"`
	}
	if err := decodeSingleJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid draft body: "+err.Error())
		return
	}
	payload := body.Payload
	if len(payload) == 0 {
		payload = body.Config
	}
	if len(payload) == 0 {
		payload = body.Bundle
	}
	if body.BaseRevision == nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "base_revision is required")
		return
	}
	if len(payload) == 0 {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "payload is required")
		return
	}
	draft, err := h.service.SaveDraft(r.Context(), *body.BaseRevision, payload)
	if err != nil {
		writeConfigError(w, err, nil)
		return
	}
	writeJSON(w, http.StatusOK, draft)
}

func (h configHandlers) validateDraft(w http.ResponseWriter, r *http.Request) {
	view, err := h.service.ValidateDraft(r.Context())
	if err != nil {
		writeConfigError(w, err, nil)
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (h configHandlers) diffDraft(w http.ResponseWriter, r *http.Request) {
	plan, err := h.service.DiffDraft(r.Context())
	if err != nil {
		writeConfigError(w, err, nil)
		return
	}
	writeJSON(w, http.StatusOK, plan)
}

func (h configHandlers) publish(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Comment string `json:"comment"`
	}
	if err := decodeOptionalJSON(w, r, &body); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "invalid publish body: "+err.Error())
		return
	}
	view, err := h.service.Publish(r.Context(), body.Comment)
	if err != nil {
		writeConfigError(w, err, nil)
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (h configHandlers) revisions(w http.ResponseWriter, r *http.Request) {
	_, limit, cursor, ok := queryPage(w, r)
	if !ok {
		return
	}
	page, err := h.service.ListRevisions(r.Context(), limit, int64(cursor))
	if err != nil {
		writeConfigError(w, err, nil)
		return
	}
	writeJSON(w, http.StatusOK, page)
}

func (h configHandlers) getRevision(w http.ResponseWriter, r *http.Request) {
	revision, err := strconv.ParseInt(r.PathValue("revision"), 10, 64)
	if err != nil || revision < 1 {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "revision must be a positive integer")
		return
	}
	view, err := h.service.GetRevision(r.Context(), revision)
	if err != nil {
		writeConfigError(w, err, nil)
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (h configHandlers) rollback(w http.ResponseWriter, r *http.Request) {
	revision, err := strconv.ParseInt(r.PathValue("revision"), 10, 64)
	if err != nil || revision < 1 {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "revision must be a positive integer")
		return
	}
	view, err := h.service.Rollback(r.Context(), revision)
	if err != nil {
		writeConfigError(w, err, nil)
		return
	}
	writeJSON(w, http.StatusOK, view)
}

func (h configHandlers) export(w http.ResponseWriter, r *http.Request) {
	redact := r.URL.Query().Get("redact_secrets") != "false"
	data, err := h.service.Export(r.Context(), redact)
	if err != nil {
		writeConfigError(w, err, nil)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}

func (h configHandlers) importBundle(w http.ResponseWriter, r *http.Request) {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
	if err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "could not read import body")
		return
	}
	var body struct {
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(data, &body); err == nil && len(body.Payload) != 0 {
		data = body.Payload
	}
	draft, err := h.service.Import(r.Context(), json.RawMessage(data))
	if err != nil {
		writeConfigError(w, err, nil)
		return
	}
	writeJSON(w, http.StatusOK, draft)
}

func decodeSingleJSON(w http.ResponseWriter, r *http.Request, target any) error {
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4<<20))
	decoder.UseNumber()
	if err := decoder.Decode(target); err != nil {
		return err
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return errors.New("request body must contain a single JSON object")
	}
	return nil
}

func decodeOptionalJSON(w http.ResponseWriter, r *http.Request, target any) error {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	if err := decoder.Decode(target); err != nil {
		return err
	}
	return nil
}

func writeConfigError(w http.ResponseWriter, err error, issues []config.Issue) {
	var validation *ValidationError
	switch {
	case errors.As(err, &validation):
		writeConfigValidationError(w, validation.View)
	case issues != nil:
		writeConfigValidationError(w, ValidationView{Valid: false, Errors: issues})
	case errors.Is(err, ErrConfigInvalid):
		writeError(w, http.StatusBadRequest, "CONFIG_VALIDATION_FAILED", err.Error())
	case errors.Is(err, ErrConfigNotFound):
		writeError(w, http.StatusNotFound, "NOT_FOUND", err.Error())
	case errors.Is(err, storage.ErrRevisionConflict):
		writeError(w, http.StatusConflict, "REVISION_CONFLICT", err.Error())
	case errors.Is(err, ErrPublishBlocked):
		writeError(w, http.StatusConflict, "PUBLISH_BLOCKED_BY_CONTROL", err.Error())
	case errors.Is(err, ErrConfigStorage):
		writeError(w, http.StatusServiceUnavailable, "STORAGE_UNAVAILABLE", err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		writeError(w, http.StatusServiceUnavailable, "CONFIG_UNAVAILABLE", "configuration operation canceled")
	default:
		writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "configuration operation failed")
	}
}

func writeConfigValidationError(w http.ResponseWriter, view ValidationView) {
	details := make([]errorDetail, 0, len(view.Errors)+len(view.Warnings))
	for _, issue := range view.Errors {
		details = append(details, errorDetail{Path: issue.Path, Message: issue.Code + ": " + issue.Message})
	}
	writeError(w, http.StatusBadRequest, "CONFIG_VALIDATION_FAILED", "configuration validation failed", details...)
}
