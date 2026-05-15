package collector

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"
)

func TestOAuthPoolCollector_NotConfigured(t *testing.T) {
	t.Setenv("AUTO_SCRIBE_UPSTREAM_OPS_BASE_URL", "")
	t.Setenv("AUTO_SCRIBE_UPSTREAM_MAX_POOL_SECRET", "")
	t.Setenv("AUTO_SCRIBE_UPSTREAM_POOL_SECRET", "")

	c := NewOAuthPoolCollector()
	obs, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("expected nil err, got %v", err)
	}
	if len(obs) == 0 {
		t.Fatalf("expected observations")
	}
	var ov OAuthOverview
	if err := json.Unmarshal(obs[0].Details, &ov); err != nil {
		t.Fatalf("unmarshal overview: %v", err)
	}
	if ov.Configured {
		t.Fatalf("expected configured=false")
	}
}

func TestOAuthPoolCollector_AggregatesAndRedacts(t *testing.T) {
	secret := "s_test_secret"
	now := time.Now().UTC()
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ops/max-pool/oauth" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if strings.TrimSpace(r.Header.Get("Authorization")) != "Bearer "+secret {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"count": 3,
			"credentials": []map[string]any{
				{"id": 1, "prefix": "p1", "email": "a@example.com", "status": "active", "expires_at": now.Add(10 * 24 * time.Hour), "last_error_code": nil, "usage_seven_day": 0.2, "usage_five_hour": 0.1, "usage_resets_at": now.Add(5 * time.Hour)},
				{"id": 2, "prefix": "p2", "email": "b@example.com", "status": "active", "expires_at": now.Add(20 * time.Minute), "last_error_code": "OAUTH_REFRESH_ERROR", "usage_seven_day": 0.3, "usage_five_hour": 0.2, "usage_resets_at": now.Add(20 * time.Minute)},
				{"id": 3, "prefix": "p3", "email": "c@example.com", "status": "expired", "expires_at": now.Add(-1 * time.Hour), "last_error_code": "OAUTH_INVALID_GRANT", "usage_seven_day": 0.4, "usage_five_hour": 0.3, "usage_resets_at": now.Add(2 * time.Hour)},
			},
			"exported": false,
		})
	}))
	defer up.Close()

	t.Setenv("AUTO_SCRIBE_UPSTREAM_OPS_BASE_URL", up.URL)
	t.Setenv("AUTO_SCRIBE_UPSTREAM_MAX_POOL_SECRET", secret)
	t.Setenv("AUTO_SCRIBE_OAUTH_EXPIRY_WINDOWS_HOURS", "168,72,24")

	// Ensure no accidental leakage through unrelated env.
	_ = os.Unsetenv("POOL_MASTER_SECRET")

	c := NewOAuthPoolCollector()
	obs, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(obs) < 1 {
		t.Fatalf("expected overview observation")
	}
	var ov OAuthOverview
	if err := json.Unmarshal(obs[0].Details, &ov); err != nil {
		t.Fatalf("unmarshal overview: %v", err)
	}
	if !ov.Configured {
		t.Fatalf("expected configured=true")
	}
	if ov.Total != 3 || ov.Active != 2 || ov.Available != 2 || ov.Unique != 3 || ov.UniqueDead != 1 || ov.AvailableGap != 1 {
		t.Fatalf("unexpected counts: %+v", ov)
	}
	if ov.AnomalyCount != 1 {
		t.Fatalf("expected anomaly_count=1, got %d", ov.AnomalyCount)
	}
	if ov.DeadishCount != 1 {
		t.Fatalf("expected deadish_count=1, got %d", ov.DeadishCount)
	}
	if ov.Window30m != 1 || ov.Window7h1h != 1 {
		t.Fatalf("unexpected windows: %+v", ov)
	}
	if !ov.ProtectionRecommended {
		t.Fatalf("expected protection recommended")
	}
	if strings.Contains(string(obs[0].Details), "p1") || strings.Contains(string(obs[0].Details), "p2") || strings.Contains(string(obs[0].Details), "p3") {
		t.Fatalf("expected redaction: overview must not include token prefixes")
	}
	if len(obs) < 3 {
		t.Fatalf("expected overview + alert + incident candidate, got %d", len(obs))
	}
	if obs[2].Source != "incident/oauth_pool_candidate" {
		t.Fatalf("unexpected third observation source: %s", obs[2].Source)
	}
	if ov.RunbookMarkdown == "" {
		t.Fatalf("expected runbook markdown")
	}
}
