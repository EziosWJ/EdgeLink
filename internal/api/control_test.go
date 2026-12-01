package api

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/EziosWJ/EdgeLink/internal/control"
)

type unavailableControlAudit struct{}

func (unavailableControlAudit) Execute(context.Context, control.ExecuteRequest) (control.Execution, error) {
	return control.Execution{}, fmt.Errorf("audit create failed: %w", control.ErrStorageUnavailable)
}

func (unavailableControlAudit) Get(string) (control.Execution, bool, error) {
	return control.Execution{}, false, control.ErrStorageUnavailable
}

func (unavailableControlAudit) List() ([]control.Execution, error) {
	return nil, control.ErrStorageUnavailable
}

func TestControlAPIReportsUnavailableAudit(t *testing.T) {
	handler := NewHandlerWithControls(nil, nil, nil, nil, nil, "test", unavailableControlAudit{})
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodPost, "/api/v1/controls/execute", `{"device_id":"dev_meter","control_template_id":"ctrl_set"}`},
		{http.MethodGet, "/api/v1/controls/an-execution", ""},
		{http.MethodGet, "/api/v1/controls", ""},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			req := httptest.NewRequestWithContext(t.Context(), tc.method, tc.path, strings.NewReader(tc.body))
			res := httptest.NewRecorder()
			handler.ServeHTTP(res, req)
			var body struct {
				Error struct{ Code, Message string }
			}
			err := json.Unmarshal(res.Body.Bytes(), &body)
			if err != nil || res.Code != http.StatusServiceUnavailable ||
				res.Header().Get("Content-Type") != "application/json; charset=utf-8" ||
				res.Header().Get("Location") != "" || body.Error.Code != "STORAGE_UNAVAILABLE" || body.Error.Message == "" {
				t.Fatalf("response = HTTP %d %v %s, decode error %v", res.Code, res.Header(), res.Body, err)
			}
		})
	}
}
