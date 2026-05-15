package handler

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/service"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/config"
)

func TestRouter_UIRendersWithoutStore(t *testing.T) {
	t.Setenv("AUTO_SCRIBE_READ_ONLY_KEY", "ro")
	t.Setenv("AUTO_SCRIBE_OPS_KEY", "ops")
	t.Setenv("AUTO_SCRIBE_ADMIN_KEY", "admin")

	cfg := config.FromEnv("ccg-auto-scribe-ui-test")
	svc := service.New(service.Deps{})
	h := NewRouter(cfg, svc)

	req := httptest.NewRequest(http.MethodGet, "/ui", nil)
	req.Header.Set("Authorization", "Bearer ro")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected %d, got %d body=%q", http.StatusOK, rr.Code, rr.Body.String())
	}

	ct := rr.Header().Get("Content-Type")
	if !strings.HasPrefix(ct, "text/html") {
		t.Fatalf("expected text/html content type, got %q", ct)
	}

	body := rr.Body.String()
	for _, want := range []string{
		"自动书记（内部）",
		"Maintenance Timeline",
		"Top Errors",
		"PG Rotation",
		"Action Runs",
		"Current PG Write Surface",
		"Planned DB / Queue Sidecars",
		"write_observations_insert",
		"write_observations_kafka_front",
		"write_observations_kafka_front_fallback",
		"write_kafka_front_candidate",
		"future_mysql_configured",
		"future_mysql_shadow_writes",
		"future_mysql_shadow_deduped",
		"future_mysql_shadow_init_error_type",
		"future_mysql_read_fallback_enabled",
		"future_mysql_read_fallback_surfaces",
		"future_mysql_read_mode",
		"future_mysql_read_primary_active",
		"future_mysql_backfill_enabled",
		"future_mysql_backfill_window_seconds",
		"future_mysql_backfill_last_at",
		"start_error_type",
		"future_kafka_configured",
		"future_mysql_probe_ok",
		"future_kafka_probe_ok",
		"future_kafka_write_mode",
		"future_kafka_topic",
		"future_kafka_writes",
		"future_kafka_write_failures",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("missing %q in UI body", want)
		}
	}
}
