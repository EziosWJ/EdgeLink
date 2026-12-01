package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/api"
	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

const publishControlWait = 3 * time.Second

// Publisher coordinates the unified publication lifecycle: validation, diff,
// in-flight control drain, local hot update and revision activation.
type Publisher struct {
	runtime *Runtime
	storage *storage.Storage
	logger  *slog.Logger
}

// NewPublisher returns a publisher for a runtime that holds persistent config
// revisions.
func NewPublisher(runtime *Runtime, persistence *storage.Storage, logger *slog.Logger) *Publisher {
	if logger == nil {
		logger = slog.Default()
	}
	return &Publisher{runtime: runtime, storage: persistence, logger: logger}
}

// Publish validates and applies bundle, then records a new active revision.
// On any apply failure the runtime is compensated and the revision is marked
// failed; the previous active revision keeps serving.
func (p *Publisher) Publish(ctx context.Context, bundle *config.Bundle, comment string) (api.PublishView, error) {
	return p.publish(ctx, bundle, comment, nil, false)
}

func (p *Publisher) publish(ctx context.Context, bundle *config.Bundle, comment string, draft *storage.ConfigDraft, rollback bool) (api.PublishView, error) {
	if p == nil || p.runtime == nil || p.storage == nil {
		return api.PublishView{}, api.ErrConfigStorage
	}
	if bundle == nil {
		return api.PublishView{}, fmt.Errorf("%w: bundle is required", api.ErrConfigInvalid)
	}
	candidate := *bundle
	bundle = &candidate
	release, err := p.runtime.Controls.BeginPublish(ctx)
	if err != nil {
		return api.PublishView{}, err
	}
	defer release()
	old := p.runtime.CurrentBundle()
	var activeRevision int64
	if old != nil {
		activeRevision = old.Revision
	}
	if draft != nil && draft.BaseRevision != activeRevision {
		return api.PublishView{}, fmt.Errorf("%w: draft targets revision %d, active is %d",
			storage.ErrRevisionConflict, draft.BaseRevision, activeRevision)
	}
	published := old
	if rollback {
		published = nil
		currentDraft, _, err := p.storage.GetDraft(ctx)
		if err != nil {
			return api.PublishView{}, fmt.Errorf("%w: read draft before rollback: %w", api.ErrConfigStorage, err)
		}
		draft = &currentDraft
	}
	view := validateBundle(bundle, published)
	if !view.Valid {
		return api.PublishView{}, &api.ValidationError{View: view}
	}
	plan := config.Diff(old, bundle)

	waitCtx, cancel := context.WithTimeout(ctx, publishControlWait)
	defer cancel()
	if err := p.waitForControls(waitCtx, old, bundle, plan); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return api.PublishView{}, fmt.Errorf("%w: in-flight control did not finish within %s", api.ErrPublishBlocked, publishControlWait)
		}
		return api.PublishView{}, fmt.Errorf("%w: %v", api.ErrPublishBlocked, err)
	}

	payload, err := json.Marshal(bundle)
	if err != nil {
		return api.PublishView{}, fmt.Errorf("%w: encode bundle: %v", api.ErrConfigStorage, err)
	}
	revision, err := p.storage.CreateRevision(ctx, bundle.SchemaVersion, payload, comment, storage.RevisionStatusFailed, time.Now())
	if err != nil {
		return api.PublishView{}, fmt.Errorf("%w: %v", api.ErrConfigStorage, err)
	}
	bundle.Revision = revision

	report, applyErr := p.runtime.ApplyBundle(ctx, bundle)
	if applyErr != nil {
		if markErr := p.storage.MarkRevisionFailed(context.WithoutCancel(ctx), revision); markErr != nil {
			p.logger.Error("mark failed revision", "revision", revision, "error", markErr)
		}
		p.logger.Error("config publish failed", "revision", revision, "error", applyErr)
		return api.PublishView{}, applyErr
	}
	if err := p.storage.ActivateRevision(context.WithoutCancel(ctx), revision); err != nil {
		// The runtime already serves the new bundle; compensate to the previous
		// one so the persisted active revision remains truthful.
		if _, rollbackErr := p.runtime.ApplyBundle(context.WithoutCancel(ctx), old); rollbackErr != nil {
			p.logger.Error("compensate after activation failure", "error", rollbackErr)
		}
		_ = p.storage.MarkRevisionFailed(context.WithoutCancel(ctx), revision)
		return api.PublishView{}, fmt.Errorf("%w: activate revision: %v", api.ErrConfigStorage, err)
	}
	if draft != nil {
		payload, err := json.Marshal(bundle)
		if err == nil {
			err = p.storage.RefreshDraft(context.WithoutCancel(ctx), *draft, bundle.SchemaVersion, revision, payload, time.Now())
		}
		if err != nil {
			p.logger.Warn("rebase published draft", "revision", revision, "error", err)
		}
	}
	return api.PublishView{
		Revision: revision, Status: storage.RevisionStatusActive, Comment: comment,
		Summary: api.ApplySummary{
			RestartedChannels:  nonNilStrings(report.RestartedChannels),
			RemovedChannels:    nonNilStrings(report.RemovedChannels),
			AddedChannels:      nonNilStrings(report.AddedChannels),
			ForwardTargets:     nonNilStrings(report.ForwardTargets),
			RulesChanged:       report.RulesChanged,
			ScriptsChanged:     report.ScriptsChanged,
			ModbusSlaveChanged: report.ModbusSlaveChanged,
		},
	}, nil
}

func (p *Publisher) waitForControls(ctx context.Context, old, next *config.Bundle, plan config.Plan) error {
	waitAll := plan.RulesChanged || plan.ScriptsChanged
	watched := make(map[string]struct{})
	affected := make(map[string]struct{}, len(plan.AffectedChannels))
	for _, id := range plan.AffectedChannels {
		affected[id] = struct{}{}
	}
	for _, id := range plan.Channels.Removed {
		affected[id] = struct{}{}
	}
	for _, id := range plan.Channels.Added {
		affected[id] = struct{}{}
	}
	for _, bundle := range []*config.Bundle{old, next} {
		if bundle == nil {
			continue
		}
		for _, device := range bundle.Devices {
			if _, ok := affected[device.ChannelID]; ok {
				watched[device.ID] = struct{}{}
			}
		}
	}
	ticker := time.NewTicker(25 * time.Millisecond)
	defer ticker.Stop()
	for {
		busy := p.runtime.Controls.BusyDevices()
		pending := false
		for _, device := range busy {
			if waitAll {
				pending = true
				break
			}
			if _, ok := watched[device]; ok {
				pending = true
				break
			}
		}
		for _, channel := range p.runtime.Controls.ManualChannels() {
			if _, ok := affected[channel]; ok {
				pending = true
				break
			}
		}
		if !pending {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// ConfigService implements the REST configuration lifecycle on top of a
// runtime and its persistent draft/revision tables.
type ConfigService struct {
	runtime   *Runtime
	storage   *storage.Storage
	publisher *Publisher
}

// NewConfigService builds the REST-facing configuration service.
func NewConfigService(runtime *Runtime, persistence *storage.Storage, publisher *Publisher) *ConfigService {
	return &ConfigService{runtime: runtime, storage: persistence, publisher: publisher}
}

func (s *ConfigService) Active(context.Context) (*config.Bundle, error) {
	bundle := s.runtime.CurrentBundle()
	if bundle == nil {
		return nil, api.ErrConfigNotFound
	}
	return bundle, nil
}

func (s *ConfigService) GetDraft(ctx context.Context) (api.DraftView, bool, error) {
	draft, found, err := s.storage.GetDraft(ctx)
	if err != nil {
		return api.DraftView{}, false, fmt.Errorf("%w: %v", api.ErrConfigStorage, err)
	}
	if !found {
		return api.DraftView{}, false, nil
	}
	return draftView(draft), true, nil
}

func draftView(draft storage.ConfigDraft) api.DraftView {
	return api.DraftView{
		SchemaVersion: draft.SchemaVersion, BaseRevision: draft.BaseRevision,
		UpdatedAt: draft.UpdatedAt, Config: json.RawMessage(draft.Payload),
	}
}

func (s *ConfigService) SaveDraft(ctx context.Context, baseRevision int64, payload json.RawMessage) (api.DraftView, error) {
	schemaVersion, err := parseBundlePayload(payload)
	if err != nil {
		return api.DraftView{}, err
	}
	if err := s.storage.SaveDraft(ctx, schemaVersion, baseRevision, payload, time.Now()); err != nil {
		if errors.Is(err, storage.ErrRevisionConflict) {
			return api.DraftView{}, err
		}
		return api.DraftView{}, fmt.Errorf("%w: %v", api.ErrConfigStorage, err)
	}
	draft, found, err := s.storage.GetDraft(ctx)
	if err != nil || !found {
		return api.DraftView{}, fmt.Errorf("%w: read back draft", api.ErrConfigStorage)
	}
	return draftView(draft), nil
}

func parseBundlePayload(payload json.RawMessage) (int, error) {
	var bundle config.Bundle
	if err := json.Unmarshal(payload, &bundle); err != nil {
		return 0, &api.ValidationError{View: api.ValidationView{Errors: []config.Issue{{
			Code: "invalid_json", Path: "", Severity: "error", Message: err.Error(),
		}}}}
	}
	if bundle.SchemaVersion < 1 {
		return 0, &api.ValidationError{View: api.ValidationView{Errors: []config.Issue{{
			Code: "schema_version", Path: "schema_version", Severity: "error",
			Message: "schema_version must be at least 1",
		}}}}
	}
	return bundle.SchemaVersion, nil
}

func validateBundle(bundle, published *config.Bundle) api.ValidationView {
	view := api.ValidationView{Errors: []config.Issue{}, Warnings: []config.Issue{}}
	for _, issue := range bundle.ValidateUpgrade(published) {
		if issue.Severity == "error" {
			view.Errors = append(view.Errors, issue)
		} else {
			view.Warnings = append(view.Warnings, issue)
		}
	}
	view.Valid = len(view.Errors) == 0
	return view
}

func (s *ConfigService) loadDraftBundle(ctx context.Context) (*config.Bundle, storage.ConfigDraft, error) {
	draft, found, err := s.storage.GetDraft(ctx)
	if err != nil {
		return nil, draft, fmt.Errorf("%w: %v", api.ErrConfigStorage, err)
	}
	if !found {
		return nil, draft, api.ErrConfigNotFound
	}
	var bundle config.Bundle
	if err := json.Unmarshal(draft.Payload, &bundle); err != nil {
		return nil, draft, &api.ValidationError{View: api.ValidationView{Errors: []config.Issue{{
			Code: "invalid_json", Path: "", Severity: "error", Message: err.Error(),
		}}}}
	}
	return &bundle, draft, nil
}

func (s *ConfigService) ValidateDraft(ctx context.Context) (api.ValidationView, error) {
	bundle, _, err := s.loadDraftBundle(ctx)
	if err != nil {
		return api.ValidationView{}, err
	}
	return validateBundle(bundle, s.runtime.CurrentBundle()), nil
}

func (s *ConfigService) DiffDraft(ctx context.Context) (config.Plan, error) {
	bundle, _, err := s.loadDraftBundle(ctx)
	if err != nil {
		return config.Plan{}, err
	}
	return config.Diff(s.runtime.CurrentBundle(), bundle), nil
}

func (s *ConfigService) Publish(ctx context.Context, comment string) (api.PublishView, error) {
	bundle, draft, err := s.loadDraftBundle(ctx)
	if err != nil {
		return api.PublishView{}, err
	}
	return s.publisher.publish(ctx, bundle, comment, &draft, false)
}

func (s *ConfigService) Rollback(ctx context.Context, revision int64) (api.PublishView, error) {
	record, found, err := s.storage.GetRevision(ctx, revision)
	if err != nil {
		return api.PublishView{}, fmt.Errorf("%w: %v", api.ErrConfigStorage, err)
	}
	if !found {
		return api.PublishView{}, api.ErrConfigNotFound
	}
	var bundle config.Bundle
	if err := json.Unmarshal(record.Payload, &bundle); err != nil {
		return api.PublishView{}, &api.ValidationError{View: api.ValidationView{Errors: []config.Issue{{
			Code: "invalid_revision_payload", Path: "", Severity: "error", Message: err.Error(),
		}}}}
	}
	return s.publisher.publish(ctx, &bundle, fmt.Sprintf("rollback to revision %d", revision), nil, true)
}

func (s *ConfigService) ListRevisions(ctx context.Context, limit int, beforeRevision int64) (api.RevisionPage, error) {
	records, hasMore, err := s.storage.ListRevisions(ctx, limit, beforeRevision)
	if err != nil {
		return api.RevisionPage{}, fmt.Errorf("%w: %v", api.ErrConfigStorage, err)
	}
	page := api.RevisionPage{Items: make([]api.RevisionView, 0, len(records)), HasMore: hasMore}
	for _, record := range records {
		page.Items = append(page.Items, api.RevisionView{
			Revision: record.Revision, SchemaVersion: record.SchemaVersion, Status: record.Status,
			Comment: record.Comment, CreatedAt: record.CreatedAt,
		})
	}
	if hasMore && len(page.Items) != 0 {
		page.NextCursor = fmt.Sprint(page.Items[len(page.Items)-1].Revision)
	}
	return page, nil
}

func (s *ConfigService) GetRevision(ctx context.Context, revision int64) (api.RevisionDetailView, error) {
	record, found, err := s.storage.GetRevision(ctx, revision)
	if err != nil {
		return api.RevisionDetailView{}, fmt.Errorf("%w: %v", api.ErrConfigStorage, err)
	}
	if !found {
		return api.RevisionDetailView{}, api.ErrConfigNotFound
	}
	return api.RevisionDetailView{
		Revision: record.Revision, SchemaVersion: record.SchemaVersion, Status: record.Status,
		Comment: record.Comment, CreatedAt: record.CreatedAt, Payload: json.RawMessage(record.Payload),
	}, nil
}

func (s *ConfigService) Export(_ context.Context, redactSecrets bool) ([]byte, error) {
	bundle := s.runtime.CurrentBundle()
	if bundle == nil {
		return nil, api.ErrConfigNotFound
	}
	data, err := bundle.Export(redactSecrets)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", api.ErrConfigStorage, err)
	}
	return data, nil
}

func (s *ConfigService) Import(ctx context.Context, payload json.RawMessage) (api.DraftView, error) {
	schemaVersion, err := parseBundlePayload(payload)
	if err != nil {
		return api.DraftView{}, err
	}
	active := s.runtime.CurrentBundle()
	var base int64
	if active != nil {
		base = active.Revision
	}
	if err := s.storage.SaveDraft(ctx, schemaVersion, base, payload, time.Now()); err != nil {
		if errors.Is(err, storage.ErrRevisionConflict) {
			return api.DraftView{}, err
		}
		return api.DraftView{}, fmt.Errorf("%w: %v", api.ErrConfigStorage, err)
	}
	draft, found, err := s.storage.GetDraft(ctx)
	if err != nil || !found {
		return api.DraftView{}, fmt.Errorf("%w: read back imported draft", api.ErrConfigStorage)
	}
	return draftView(draft), nil
}

func nonNilStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}

// ApplySummaryFromReport is a convenience for external callers.
func ApplySummaryFromReport(report ApplyReport) api.ApplySummary {
	return api.ApplySummary{
		RestartedChannels: nonNilStrings(slices.Clone(report.RestartedChannels)),
		RemovedChannels:   nonNilStrings(slices.Clone(report.RemovedChannels)),
		AddedChannels:     nonNilStrings(slices.Clone(report.AddedChannels)),
		ForwardTargets:    nonNilStrings(slices.Clone(report.ForwardTargets)),
		RulesChanged:      report.RulesChanged, ScriptsChanged: report.ScriptsChanged,
		ModbusSlaveChanged: report.ModbusSlaveChanged,
	}
}
