package mysqlshadow

import (
	"strings"
	"testing"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/pgstore"
)

func TestMySQLDSNFromURL(t *testing.T) {
	dsn, err := mysqlDSNFromURL("mysql://user:pass@example.com:3307/autoscribe?ssl-mode=REQUIRED")
	if err != nil {
		t.Fatalf("mysqlDSNFromURL: %v", err)
	}
	for _, want := range []string{
		"user:pass@tcp(example.com:3307)/autoscribe",
		"tls=skip-verify",
		"parseTime=true",
	} {
		if !strings.Contains(dsn, want) {
			t.Fatalf("dsn=%q missing %q", dsn, want)
		}
	}
}

func TestMySQLDSNFromURLVerifyIdentity(t *testing.T) {
	dsn, err := mysqlDSNFromURL("mysql://user:pass@example.com:3307/autoscribe?ssl-mode=VERIFY_IDENTITY")
	if err != nil {
		t.Fatalf("mysqlDSNFromURL: %v", err)
	}
	if !strings.Contains(dsn, "tls=true") {
		t.Fatalf("dsn=%q missing tls=true", dsn)
	}
}

func TestSnapshotDisabled(t *testing.T) {
	var s *Store
	got := s.Snapshot()
	if got.Enabled {
		t.Fatalf("expected disabled snapshot: %#v", got)
	}
}

func TestObservationShadowKeyDeterministic(t *testing.T) {
	at := time.Date(2026, 3, 24, 8, 0, 0, 123456000, time.UTC)
	objType := "http_probe"
	objID := "trace-1"
	obs := pgstore.Observation{
		ObservedAt: at,
		Severity:   "warning",
		Source:     "call/proxy",
		Summary:    "proxy failed",
		Details:    []byte(`{"error_type":"timeout"}`),
		ObjectType: &objType,
		ObjectID:   &objID,
		Tags:       []string{"call", "alert"},
	}
	got1 := observationShadowKey(obs)
	got2 := observationShadowKey(obs)
	if got1 == "" || got1 != got2 {
		t.Fatalf("observationShadowKey not deterministic: %q vs %q", got1, got2)
	}
}

func TestEventShadowKeyCanonicalizesPayloadOrder(t *testing.T) {
	payloadA := map[string]any{
		"report_id": int64(7),
		"title":     "hello",
		"meta": map[string]any{
			"b": true,
			"a": "x",
		},
	}
	payloadB := map[string]any{
		"title":     "hello",
		"report_id": int64(7),
		"meta": map[string]any{
			"a": "x",
			"b": true,
		},
	}
	gotA := eventShadowKey("reports.insert", "7", payloadA)
	gotB := eventShadowKey("reports.insert", "7", payloadB)
	if gotA == "" || gotA != gotB {
		t.Fatalf("eventShadowKey not canonical: %q vs %q", gotA, gotB)
	}
}
