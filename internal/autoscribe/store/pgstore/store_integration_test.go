package pgstore

import (
	"context"
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/platform/postgres"
)

func testDatabaseURLAutoScribe(t *testing.T) string {
	t.Helper()
	if v := os.Getenv("TEST_DATABASE_URL"); v != "" {
		return v
	}
	if v := os.Getenv("DATABASE_URL"); v != "" {
		return v
	}
	t.Skip("TEST_DATABASE_URL/DATABASE_URL not set")
	return ""
}

var nonIdent = regexp.MustCompile(`[^a-z0-9_]+`)

func schemaName(t *testing.T, prefix string) string {
	t.Helper()
	raw := strings.ToLower(strings.TrimSpace(prefix + "_" + t.Name()))
	raw = strings.ReplaceAll(raw, "/", "_")
	raw = nonIdent.ReplaceAllString(raw, "_")
	raw = strings.Trim(raw, "_")
	if raw == "" {
		raw = "test"
	}
	if len(raw) > 48 {
		raw = raw[:48]
	}
	return raw
}

func TestStore_AutoScribe_EnsureWriteCleanup(t *testing.T) {
	ctx := context.Background()
	pool, err := postgres.NewPool(ctx, postgres.Config{
		DatabaseURL:       testDatabaseURLAutoScribe(t),
		MaxConns:          4,
		MinConns:          0,
		MaxConnLifetime:   2 * time.Minute,
		MaxConnIdleTime:   30 * time.Second,
		HealthCheckPeriod: 30 * time.Second,
		ConnectTimeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	t.Cleanup(pool.Close)

	schema := schemaName(t, "it_as")
	store := NewWithSchema(pool, schema)
	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+quoteIdent(schema)+` CASCADE`)
	})

	if err := store.EnsureSchema(ctx); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}

	cr, err := store.StartCheckRun(ctx, "heartbeat", nil)
	if err != nil {
		t.Fatalf("StartCheckRun: %v", err)
	}
	if err := store.InsertObservation(ctx, Observation{
		ObservedAt: time.Now().UTC(),
		Severity:   "info",
		Source:     "test",
		Summary:    "hello",
	}); err != nil {
		t.Fatalf("InsertObservation: %v", err)
	}
	q := true
	if err := store.FinishCheckRun(ctx, cr.ID, &q, "finished", ptr("ok")); err != nil {
		t.Fatalf("FinishCheckRun: %v", err)
	}

	if _, err := store.Cleanup(ctx, 1); err != nil {
		t.Fatalf("Cleanup: %v", err)
	}
}

func TestStore_AutoScribe_SearchCallsAndTopErrors(t *testing.T) {
	ctx := context.Background()
	pool, err := postgres.NewPool(ctx, postgres.Config{
		DatabaseURL:       testDatabaseURLAutoScribe(t),
		MaxConns:          4,
		MinConns:          0,
		MaxConnLifetime:   2 * time.Minute,
		MaxConnIdleTime:   30 * time.Second,
		HealthCheckPeriod: 30 * time.Second,
		ConnectTimeout:    5 * time.Second,
	})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	t.Cleanup(pool.Close)

	schema := schemaName(t, "it_as")
	store := NewWithSchema(pool, schema)
	t.Cleanup(func() {
		_, _ = pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+quoteIdent(schema)+` CASCADE`)
	})
	if err := store.EnsureSchema(ctx); err != nil {
		t.Fatalf("EnsureSchema: %v", err)
	}

	now := time.Now().UTC()
	curAt := now.Add(-2 * time.Minute)
	prevAt := now.Add(-12 * time.Minute)

	fp := "fp_test_1"
	d1, _ := json.Marshal(map[string]any{"error_type": "timeout", "error_fp": fp})
	objType := "synthetic_step"
	objID := "s1"
	if err := store.InsertObservation(ctx, Observation{
		ObservedAt: curAt,
		Severity:   "warning",
		Source:     "call/synthetic",
		Summary:    "synthetic call failed",
		Details:    d1,
		ObjectType: &objType,
		ObjectID:   &objID,
		Tags:       []string{"call", "synthetic", "alert"},
	}); err != nil {
		t.Fatalf("InsertObservation(cur): %v", err)
	}
	if err := store.InsertObservation(ctx, Observation{
		ObservedAt: prevAt,
		Severity:   "warning",
		Source:     "call/synthetic",
		Summary:    "synthetic call failed",
		Details:    d1,
		ObjectType: &objType,
		ObjectID:   &objID,
		Tags:       []string{"call", "synthetic", "alert"},
	}); err != nil {
		t.Fatalf("InsertObservation(prev): %v", err)
	}
	if err := store.InsertObservation(ctx, Observation{
		ObservedAt: curAt,
		Severity:   "warning",
		Source:     "collector/pg",
		Summary:    "pg ping failed",
		Details:    d1,
		Tags:       []string{"alert"},
	}); err != nil {
		t.Fatalf("InsertObservation(dep): %v", err)
	}

	since := now.Add(-10 * time.Minute)
	until := now.Add(1 * time.Second)
	calls, err := store.SearchCalls(ctx, CallSearchQuery{
		Since: since,
		Until: until,
		Limit: 50,
	})
	if err != nil {
		t.Fatalf("SearchCalls: %v", err)
	}
	if len(calls) == 0 {
		t.Fatalf("expected calls")
	}

	top, err := store.TopErrors(ctx, TopErrorsQuery{
		Since: since,
		Until: until,
		Limit: 20,
	})
	if err != nil {
		t.Fatalf("TopErrors: %v", err)
	}
	if len(top.Groups) == 0 {
		t.Fatalf("expected groups")
	}
	if top.DependencyAlerts["collector/pg"] == 0 {
		t.Fatalf("expected dependency alerts")
	}
}

func ptr(v string) *string { return &v }
