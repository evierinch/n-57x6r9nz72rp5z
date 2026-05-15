package handler

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/service"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/config"
)

func TestRouter_AuthMatrixAndContracts(t *testing.T) {
	t.Setenv("AUTO_SCRIBE_READ_ONLY_KEY", "ro")
	t.Setenv("AUTO_SCRIBE_OPS_KEY", "ops")
	t.Setenv("AUTO_SCRIBE_ADMIN_KEY", "admin")

	cfg := config.FromEnv("ccg-auto-scribe-test")
	svc := service.New(service.Deps{})
	h := NewRouter(cfg, svc)

	cases := []struct {
		name   string
		path   string
		auth   string
		status int
	}{
		{"ping_unauth", "/ping", "", http.StatusOK},
		{"ping_ro", "/ping", "Bearer ro", http.StatusOK},
		{"health_unauth", "/health", "", http.StatusUnauthorized},
		{"health_ro", "/health", "Bearer ro", http.StatusOK},
		{"observations_ro_store_missing", "/observations", "Bearer ro", http.StatusServiceUnavailable},
		{"reports_latest_ro_store_missing", "/reports/latest", "Bearer ro", http.StatusServiceUnavailable},
		{"prs_list_ro_store_missing", "/prs", "Bearer ro", http.StatusServiceUnavailable},
		{"pr_get_ro_store_missing", "/prs/1", "Bearer ro", http.StatusServiceUnavailable},
		{"proposal_patch_get_ro_store_missing", "/proposals/patch/1", "Bearer ro", http.StatusServiceUnavailable},
		{"bundle_ro_store_missing", "/evidence/bundle/export", "Bearer ro", http.StatusServiceUnavailable},
		{"actions_mode_set_forbidden_ro", "/actions/mode", "Bearer ro", http.StatusForbidden},
		{"credentials_confirm_ops_store_missing", "/credentials/oauth/confirm", "Bearer ops", http.StatusServiceUnavailable},
		{"proposal_note_ops_store_missing", "/proposals/note", "Bearer ops", http.StatusServiceUnavailable},
		{"proposal_patch_ops_store_missing", "/proposals/patch", "Bearer ops", http.StatusServiceUnavailable},
		{"proposal_patch_promote_ops_store_missing", "/proposals/patch/1/promote-pr", "Bearer ops", http.StatusServiceUnavailable},
		{"pr_sync_ops_store_missing", "/prs/1/sync", "Bearer ops", http.StatusServiceUnavailable},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			method := http.MethodGet
			if tc.path == "/actions/mode" || tc.path == "/credentials/oauth/confirm" || tc.path == "/proposals/note" || tc.path == "/proposals/patch" || tc.path == "/proposals/patch/1/promote-pr" || tc.path == "/prs/1/sync" {
				method = http.MethodPost
			}
			var body *bytes.Reader
			if tc.path == "/proposals/note" || tc.path == "/proposals/patch" || tc.path == "/proposals/patch/1/promote-pr" {
				body = bytes.NewReader([]byte(`{}`))
			} else {
				body = bytes.NewReader(nil)
			}
			req := httptest.NewRequest(method, tc.path, body)
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			if rr.Code != tc.status {
				t.Fatalf("expected %d, got %d body=%q env_admin=%q", tc.status, rr.Code, rr.Body.String(), os.Getenv("AUTO_SCRIBE_ADMIN_KEY"))
			}
		})
	}
}
