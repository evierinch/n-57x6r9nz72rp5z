package actions

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/authz"
)

func TestPlanNeonPoolRotate_PicksTarget(t *testing.T) {
	neonSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/projects" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"projects": []map[string]any{
				{"id": "p1", "name": "pg1", "active_time": 95_000, "quota_reset_at": "2026-03-01T00:00:00Z"},
				{"id": "p2", "name": "pg2", "active_time": 10_000, "quota_reset_at": "2026-03-01T00:00:00Z"},
				{"id": "p3", "name": "pg3", "active_time": 50_000, "quota_reset_at": "2026-03-01T00:00:00Z"},
			},
		})
	}))
	defer neonSrv.Close()

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ops/pg-rotation/status" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":  true,
			"now": "2026-02-23T00:00:00Z",
			"pg": map[string]any{
				"pg_slot": "pg1",
			},
		})
	}))
	defer up.Close()

	t.Setenv("AUTO_SCRIBE_NEON_BASE_URL", neonSrv.URL)
	t.Setenv("AUTO_SCRIBE_NEON_API_KEY", "k")
	t.Setenv("AUTO_SCRIBE_NEON_ORG_ID", "org")
	t.Setenv("AUTO_SCRIBE_NEON_BUDGET_SECONDS", "100000")
	t.Setenv("AUTO_SCRIBE_NEON_ROTATE_TIME_LEFT_THRESHOLD_SECONDS", "10000")
	t.Setenv("AUTO_SCRIBE_NEON_SLOT_PG1_PROJECT_ID", "p1")
	t.Setenv("AUTO_SCRIBE_NEON_SLOT_PG2_PROJECT_ID", "p2")
	t.Setenv("AUTO_SCRIBE_NEON_SLOT_PG3_PROJECT_ID", "p3")

	out, warn, _, err := planNeonPoolRotate(context.Background(), UpstreamConfig{BaseURL: up.URL, AdminKey: "adm", Timeout: 2 * time.Second}, map[string]any{})
	if err != nil {
		t.Fatalf("planNeonPoolRotate: %v", err)
	}
	if got := strings.ToLower(strings.TrimSpace(out["to_slot"].(string))); got != "pg2" {
		t.Fatalf("expected to_slot pg2, got %q", got)
	}
	if v, ok := out["rotate_needed"].(bool); !ok || !v {
		t.Fatalf("expected rotate_needed=true, got %+v (warn=%v)", out["rotate_needed"], warn)
	}
}

func TestRotateOnce_SafeMigrationParams_NoProbeAll(t *testing.T) {
	t.Setenv("AUTO_SCRIBE_NEON_PROBE_TARGET_AFTER_MIGRATE", "true")

	var migrateBody map[string]any
	var forceBody map[string]any
	probeSeen := false
	probeAllSeen := false

	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ops/pg-rotation/migrate-baseline":
			_ = json.NewDecoder(r.Body).Decode(&migrateBody)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok": true,
				"migration": map[string]any{
					"ok":        true,
					"from_slot": "pg1",
					"to_slot":   "pg2",
					"total_rows": 1,
					"total_ms":   1,
				},
			})
		case "/ops/pg-rotation/probe":
			probeSeen = true
			if raw := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("all"))); raw == "1" || raw == "true" || raw == "yes" || raw == "y" {
				probeAllSeen = true
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok": true,
				"slots": []map[string]any{
					{"slot": r.URL.Query().Get("slot"), "configured": true, "ok": true},
				},
			})
		case "/ops/pg-rotation/force":
			_ = json.NewDecoder(r.Body).Decode(&forceBody)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": true})
		case "/ops/pg-rotation/status":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"ok": true,
				"pg": map[string]any{
					"pg_force_active": true,
					"pg_force_slot":   "pg2",
				},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
	}))
	defer up.Close()

	client := newUpstreamClient(UpstreamConfig{BaseURL: up.URL, AdminKey: "adm", Timeout: 2 * time.Second})

	out, err := rotateOnce(context.Background(), authz.Actor{Role: authz.RoleAdmin}, client, rotateOnceInput{
		FromSlot:                 "pg1",
		ToSlot:                   "pg2",
		StatementTimeoutMS:       90000,
		ForceDurationMinutes:     60,
		ForceReason:              "t",
		ApplyNow:                 false,
		RestartWorkers:           false,
		VerifyObserveSeconds:     0,
		VerifyOldMaxDeltaSeconds: 0,
		MetricsOK:                false,
		NeonBefore:               map[string]int64{},
		NeonCfg:                  neonPoolConfig{},
	})
	if err != nil {
		t.Fatalf("rotateOnce: %v (out=%v)", err, out)
	}

	if migrateBody == nil {
		t.Fatalf("expected migrate body")
	}
	if migrateBody["from_slot"] != "pg1" || migrateBody["to_slot"] != "pg2" {
		t.Fatalf("unexpected migrate slots: %+v", migrateBody)
	}
	if v, ok := migrateBody["oauth_merge"].(bool); !ok || v {
		t.Fatalf("expected oauth_merge=false, got %+v", migrateBody["oauth_merge"])
	}
	if v, ok := migrateBody["oauth_merge_all_slots"].(bool); !ok || v {
		t.Fatalf("expected oauth_merge_all_slots=false, got %+v", migrateBody["oauth_merge_all_slots"])
	}
	if v, ok := migrateBody["oauth_purge_invalid_grant_dead"].(bool); !ok || v {
		t.Fatalf("expected oauth_purge_invalid_grant_dead=false, got %+v", migrateBody["oauth_purge_invalid_grant_dead"])
	}

	if forceBody == nil || forceBody["slot"] != "pg2" {
		t.Fatalf("unexpected force body: %+v", forceBody)
	}

	if !probeSeen {
		t.Fatalf("expected probe to be called")
	}
	if probeAllSeen {
		t.Fatalf("expected no probe?all=1 calls")
	}
}
