package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/EziosWJ/EdgeLink/internal/config"
	"github.com/EziosWJ/EdgeLink/internal/storage"
)

type fakeConfigService struct {
	active      *config.Bundle
	draft       DraftView
	draftFound  bool
	getErr      error
	saveErr     error
	validation  ValidationView
	publish     PublishView
	publishErr  error
	rollback    PublishView
	rollbackErr error
	revisions   RevisionPage
	exported    []byte
	exportErr   error
	importErr   error

	gotBase    int64
	gotComment string
	gotPayload json.RawMessage
}

func (f *fakeConfigService) Active(context.Context) (*config.Bundle, error) {
	return f.active, nil
}

func (f *fakeConfigService) GetDraft(context.Context) (DraftView, bool, error) {
	return f.draft, f.draftFound, f.getErr
}

func (f *fakeConfigService) SaveDraft(_ context.Context, base int64, payload json.RawMessage) (DraftView, error) {
	f.gotBase, f.gotPayload = base, payload
	if f.saveErr != nil {
		return DraftView{}, f.saveErr
	}
	f.draftFound = true
	return f.draft, nil
}

func (f *fakeConfigService) ValidateDraft(context.Context) (ValidationView, error) {
	return f.validation, nil
}

func (f *fakeConfigService) DiffDraft(context.Context) (config.Plan, error) {
	return config.Plan{AffectedChannels: []string{"ch_b"}}, nil
}

func (f *fakeConfigService) Publish(_ context.Context, comment string) (PublishView, error) {
	f.gotComment = comment
	return f.publish, f.publishErr
}

func (f *fakeConfigService) Rollback(context.Context, int64) (PublishView, error) {
	return f.rollback, f.rollbackErr
}

func (f *fakeConfigService) ListRevisions(context.Context, int, int64) (RevisionPage, error) {
	return f.revisions, nil
}

func (f *fakeConfigService) GetRevision(context.Context, int64) (RevisionDetailView, error) {
	if f.revisions.Items == nil {
		return RevisionDetailView{}, ErrConfigNotFound
	}
	item := f.revisions.Items[0]
	return RevisionDetailView{
		Revision: item.Revision, SchemaVersion: item.SchemaVersion, Status: item.Status,
		Comment: item.Comment, CreatedAt: item.CreatedAt, Payload: json.RawMessage(`{"schema_version":1}`),
	}, nil
}

func (f *fakeConfigService) Export(context.Context, bool) ([]byte, error) {
	return f.exported, f.exportErr
}

func (f *fakeConfigService) Import(_ context.Context, payload json.RawMessage) (DraftView, error) {
	f.gotPayload = payload
	if f.importErr != nil {
		return DraftView{}, f.importErr
	}
	return f.draft, nil
}

func configServer(service ConfigService) *httptest.Server {
	return httptest.NewServer(NewHandlerWithOptions(Services{Config: service}))
}

func doConfig(t *testing.T, server *httptest.Server, method, path, body string) (int, []byte) {
	t.Helper()
	request, err := http.NewRequest(method, server.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, data
}

func TestConfigDraftRoutes(t *testing.T) {
	service := &fakeConfigService{
		active:     &config.Bundle{SchemaVersion: 1, Revision: 4},
		draftFound: true,
		draft: DraftView{
			SchemaVersion: 1, BaseRevision: 4, UpdatedAt: time.Now(), Config: json.RawMessage(`{"schema_version":1}`),
		},
		validation: ValidationView{Valid: false, Errors: []config.Issue{{
			Code: "missing_reference", Path: "devices[0].channel_id", Severity: "error", Message: "unknown channel",
		}}},
	}
	server := configServer(service)
	defer server.Close()

	status, body := doConfig(t, server, http.MethodGet, "/api/v1/config/active", "")
	if status != http.StatusOK || !strings.Contains(string(body), `"revision":4`) {
		t.Fatalf("active = %d %s", status, body)
	}
	status, body = doConfig(t, server, http.MethodGet, "/api/v1/config/draft", "")
	if status != http.StatusOK {
		t.Fatalf("draft read = %d %s", status, body)
	}
	status, body = doConfig(t, server, http.MethodPut, "/api/v1/config/draft", `{"payload":{"schema_version":1}}`)
	if status != http.StatusBadRequest || !strings.Contains(string(body), "base_revision") {
		t.Fatalf("draft without base = %d %s", status, body)
	}
	status, _ = doConfig(t, server, http.MethodPut, "/api/v1/config/draft", `{"base_revision":4,"payload":{"schema_version":1}}`)
	if status != http.StatusOK || service.gotBase != 4 {
		t.Fatalf("draft save = %d, base=%d", status, service.gotBase)
	}
	status, body = doConfig(t, server, http.MethodPost, "/api/v1/config/draft/validate", "")
	if status != http.StatusOK || !strings.Contains(string(body), `"valid":false`) {
		t.Fatalf("validate = %d %s", status, body)
	}
	status, body = doConfig(t, server, http.MethodPost, "/api/v1/config/draft/diff", "")
	if status != http.StatusOK || !strings.Contains(string(body), `"ch_b"`) {
		t.Fatalf("diff = %d %s", status, body)
	}

	service.saveErr = storage.ErrRevisionConflict
	status, body = doConfig(t, server, http.MethodPut, "/api/v1/config/draft", `{"base_revision":3,"payload":{}}`)
	if status != http.StatusConflict || !strings.Contains(string(body), "REVISION_CONFLICT") {
		t.Fatalf("conflict = %d %s", status, body)
	}
}

func TestConfigPublishAndRollbackRoutes(t *testing.T) {
	service := &fakeConfigService{
		publish: PublishView{Revision: 5, Status: "active", Summary: ApplySummary{
			RestartedChannels: []string{"ch_b"},
		}},
	}
	server := configServer(service)
	defer server.Close()

	status, body := doConfig(t, server, http.MethodPost, "/api/v1/config/publish", `{"comment":"b change"}`)
	if status != http.StatusOK || !strings.Contains(string(body), `"revision":5`) || service.gotComment != "b change" {
		t.Fatalf("publish = %d %s, comment=%q", status, body, service.gotComment)
	}
	service.publishErr = &ValidationError{View: ValidationView{Errors: []config.Issue{{
		Code: "missing_reference", Path: "devices[0].channel_id", Severity: "error", Message: "unknown channel",
	}}}}
	status, body = doConfig(t, server, http.MethodPost, "/api/v1/config/publish", "")
	if status != http.StatusBadRequest || !strings.Contains(string(body), "CONFIG_VALIDATION_FAILED") ||
		!strings.Contains(string(body), "devices[0].channel_id") {
		t.Fatalf("validation failure = %d %s", status, body)
	}
	service.publishErr = ErrPublishBlocked
	status, body = doConfig(t, server, http.MethodPost, "/api/v1/config/publish", "")
	if status != http.StatusConflict || !strings.Contains(string(body), "PUBLISH_BLOCKED_BY_CONTROL") {
		t.Fatalf("blocked publish = %d %s", status, body)
	}
	status, body = doConfig(t, server, http.MethodPost, "/api/v1/config/rollback/notanumber", "")
	if status != http.StatusBadRequest {
		t.Fatalf("bad rollback revision = %d %s", status, body)
	}
	service.rollback = PublishView{Revision: 6, Status: "active"}
	status, body = doConfig(t, server, http.MethodPost, "/api/v1/config/rollback/2", "")
	if status != http.StatusOK || !strings.Contains(string(body), `"revision":6`) {
		t.Fatalf("rollback = %d %s", status, body)
	}
}

func TestConfigExportImportAndRevisions(t *testing.T) {
	service := &fakeConfigService{
		exported: []byte(`{"schema_version":1,"system":{}}`),
		draft:    DraftView{SchemaVersion: 1, BaseRevision: 1, Config: json.RawMessage(`{}`)},
		revisions: RevisionPage{Items: []RevisionView{{
			Revision: 3, SchemaVersion: 1, Status: "active", Comment: "test",
		}}, HasMore: true, NextCursor: "3"},
	}
	server := configServer(service)
	defer server.Close()

	status, body := doConfig(t, server, http.MethodGet, "/api/v1/config/export?redact_secrets=false", "")
	if status != http.StatusOK || string(body) != `{"schema_version":1,"system":{}}` {
		t.Fatalf("export = %d %s", status, body)
	}
	status, body = doConfig(t, server, http.MethodPost, "/api/v1/config/import", `{"schema_version":1,"system":{}}`)
	if status != http.StatusOK || !strings.Contains(string(service.gotPayload), "schema_version") {
		t.Fatalf("import = %d %s payload=%s", status, body, service.gotPayload)
	}
	status, body = doConfig(t, server, http.MethodPost, "/api/v1/config/import", `{"payload":{"schema_version":1}}`)
	if status != http.StatusOK || !json.Valid(service.gotPayload) {
		t.Fatalf("wrapped import = %d %s payload=%s", status, body, service.gotPayload)
	}
	status, body = doConfig(t, server, http.MethodGet, "/api/v1/config/revisions?limit=2", "")
	if status != http.StatusOK || !strings.Contains(string(body), `"next_cursor":"3"`) ||
		!strings.Contains(string(body), `"revision":3`) {
		t.Fatalf("revisions = %d %s", status, body)
	}
	status, body = doConfig(t, server, http.MethodGet, "/api/v1/config/revisions/3", "")
	if status != http.StatusOK || !strings.Contains(string(body), `"payload"`) ||
		!strings.Contains(string(body), `"revision":3`) {
		t.Fatalf("revision detail = %d %s", status, body)
	}
	status, _ = doConfig(t, server, http.MethodGet, "/api/v1/config/revisions/0", "")
	if status != http.StatusBadRequest {
		t.Fatalf("revision detail with 0 = %d", status)
	}
	service.importErr = errors.New("boom")
	status, _ = doConfig(t, server, http.MethodPost, "/api/v1/config/import", `{"schema_version":1}`)
	if status != http.StatusInternalServerError {
		t.Fatalf("import failure = %d", status)
	}
}
