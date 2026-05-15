package service

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/queue"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/kafkafront"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/mysqlshadow"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/pgstore"
	goredis "github.com/redis/go-redis/v9"
)

func TestHealth_QueueBacklogAndTotalsVisible(t *testing.T) {
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("miniredis.Run: %v", err)
	}
	defer mr.Close()
	rc := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), MaxRetries: 0})
	defer rc.Close()
	q := queue.NewRedisQueue(rc, queue.Options{})
	svc := New(Deps{RedisClient: rc, Queue: q})
	svc.mu.Lock()
	svc.totalEnqueueAttempts = 3
	svc.totalEnqueueAccepted = 2
	svc.totalEnqueueDeduped = 1
	svc.totalIngestProcessed = 5
	svc.totalIngestFailed = 2
	svc.mu.Unlock()
	if _, err := q.Enqueue(context.Background(), queue.Task{ID: "t1", Type: "x"}); err != nil {
		t.Fatalf("enqueue1: %v", err)
	}
	if _, err := q.Enqueue(context.Background(), queue.Task{ID: "t2", Type: "x"}); err != nil {
		t.Fatalf("enqueue2: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	health := svc.Health(ctx)
	backlog, _ := health.Queue["backlog"].(int64)
	if backlog != 2 {
		t.Fatalf("backlog=%v queue=%#v", health.Queue["backlog"], health.Queue)
	}
	if got := health.Scheduler["collectors_enqueue_total"]; got != int64(3) {
		t.Fatalf("collectors_enqueue_total=%v", got)
	}
	if got := health.Scheduler["ingest_total_processed"]; got != int64(5) {
		t.Fatalf("ingest_total_processed=%v", got)
	}
}

func TestHealth_FutureSidecarsVisible(t *testing.T) {
	mysqlLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mysql: %v", err)
	}
	defer mysqlLn.Close()
	kafkaLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen kafka: %v", err)
	}
	defer kafkaLn.Close()

	t.Setenv("AUTO_SCRIBE_MYSQL_URL", "mysql://user:pass@"+mysqlLn.Addr().String()+"/autoscribe")
	t.Setenv("AUTO_SCRIBE_KAFKA_BOOTSTRAP", kafkaLn.Addr().String()+",127.0.0.1:1")

	svc := New(Deps{})
	health := svc.Health(context.Background())

	if got := health.Sidecars["primary_store"]; got != "postgres" {
		t.Fatalf("primary_store=%v", got)
	}
	if got := health.Sidecars["queue_store"]; got != "valkey" {
		t.Fatalf("queue_store=%v", got)
	}
	if got := health.Sidecars["future_mysql_configured"]; got != true {
		t.Fatalf("future_mysql_configured=%v", got)
	}
	if got := health.Sidecars["future_mysql_active"]; got != false {
		t.Fatalf("future_mysql_active=%v", got)
	}
	if got := health.Sidecars["future_kafka_configured"]; got != true {
		t.Fatalf("future_kafka_configured=%v", got)
	}
	if got := health.Sidecars["future_kafka_bootstrap_count"]; got != 2 {
		t.Fatalf("future_kafka_bootstrap_count=%v", got)
	}
	if got := health.Sidecars["future_mysql_probe_ok"]; got != true {
		t.Fatalf("future_mysql_probe_ok=%v", got)
	}
	if got := health.Sidecars["future_kafka_probe_ok"]; got != false {
		t.Fatalf("future_kafka_probe_ok=%v", got)
	}
	if got := health.Sidecars["future_kafka_probe_reachable_count"]; got != 1 {
		t.Fatalf("future_kafka_probe_reachable_count=%v", got)
	}
	if got := health.Sidecars["future_kafka_probe_total_count"]; got != 2 {
		t.Fatalf("future_kafka_probe_total_count=%v", got)
	}
	if got := health.Sidecars["future_sidecars_ready"]; got != true {
		t.Fatalf("future_sidecars_ready=%v", got)
	}
	if got := health.Sidecars["future_sidecars_takeover"]; got != "manual_only" {
		t.Fatalf("future_sidecars_takeover=%v", got)
	}
	if got := health.Sidecars["future_storage_role"]; got != "preprovisioned_only" {
		t.Fatalf("future_storage_role=%v", got)
	}
	if got := health.Store["write_observations_insert"]; got != int64(0) {
		t.Fatalf("write_observations_insert=%v", got)
	}
	if got := health.Store["write_kafka_front_candidate"]; got != "observations.insert" {
		t.Fatalf("write_kafka_front_candidate=%v", got)
	}
	if got := health.Store["write_mysql_candidate"]; got != "none" {
		t.Fatalf("write_mysql_candidate=%v", got)
	}
	if _, ok := health.Sidecars["future_mysql_fp"].(string); !ok {
		t.Fatalf("future_mysql_fp missing or not string: %#v", health.Sidecars["future_mysql_fp"])
	}
	if _, ok := health.Sidecars["future_kafka_fp"].(string); !ok {
		t.Fatalf("future_kafka_fp missing or not string: %#v", health.Sidecars["future_kafka_fp"])
	}
}

type fakeKafkaMirror struct {
	snap kafkafront.Snapshot
}

func (f *fakeKafkaMirror) Snapshot() kafkafront.Snapshot { return f.snap }
func (f *fakeKafkaMirror) MirrorObservation(context.Context, pgstore.Observation) error { return nil }
func (f *fakeKafkaMirror) MirrorReport(context.Context, int64, *int64, string, *string, []byte) error {
	return nil
}
func (f *fakeKafkaMirror) MirrorCheckRunStart(context.Context, pgstore.CheckRun, []byte) error {
	return nil
}
func (f *fakeKafkaMirror) MirrorCheckRunFinish(context.Context, int64, *bool, string, *string) error {
	return nil
}
func (f *fakeKafkaMirror) MirrorActionRunCreate(context.Context, int64, *string, *string, string, []byte) error {
	return nil
}
func (f *fakeKafkaMirror) MirrorActionRunUpdate(context.Context, int64, pgstore.ActionRunUpdate) error {
	return nil
}
func (f *fakeKafkaMirror) MirrorPRRunCreate(context.Context, int64, pgstore.CreatePRRunParams) error {
	return nil
}
func (f *fakeKafkaMirror) MirrorPRRunUpdate(context.Context, pgstore.UpdatePRRunResultParams) error {
	return nil
}
func (f *fakeKafkaMirror) EnqueueObservation(context.Context, pgstore.Observation) error { return nil }
func (f *fakeKafkaMirror) ReadObservation(context.Context) (*kafkafront.ObservationEnvelope, bool, error) {
	return nil, false, nil
}
func (f *fakeKafkaMirror) CommitObservation(context.Context, *kafkafront.ObservationEnvelope) error {
	return nil
}

type fakeMySQLShadow struct {
	snap         mysqlshadow.Snapshot
	obsWrites    int
	reportWrites int
}

func (f *fakeMySQLShadow) MirrorObservation(context.Context, pgstore.Observation) error {
	f.obsWrites++
	return nil
}
func (f *fakeMySQLShadow) Snapshot() mysqlshadow.Snapshot { return f.snap }
func (f *fakeMySQLShadow) MirrorReport(context.Context, int64, *int64, string, *string, []byte) error {
	f.reportWrites++
	return nil
}
func (f *fakeMySQLShadow) MirrorCheckRunStart(context.Context, pgstore.CheckRun, []byte) error {
	return nil
}
func (f *fakeMySQLShadow) MirrorCheckRunFinish(context.Context, int64, *bool, string, *string) error {
	return nil
}
func (f *fakeMySQLShadow) MirrorActionRunCreate(context.Context, int64, *string, *string, string, []byte) error {
	return nil
}
func (f *fakeMySQLShadow) MirrorActionRunUpdate(context.Context, int64, pgstore.ActionRunUpdate) error {
	return nil
}
func (f *fakeMySQLShadow) MirrorPRRunCreate(context.Context, int64, pgstore.CreatePRRunParams) error {
	return nil
}
func (f *fakeMySQLShadow) MirrorPRRunUpdate(context.Context, pgstore.UpdatePRRunResultParams) error {
	return nil
}
func (f *fakeMySQLShadow) ListObservationShadows(context.Context, pgstore.ObservationListQuery) ([]pgstore.ObservationRow, error) {
	return nil, nil
}
func (f *fakeMySQLShadow) LatestReportShadow(context.Context) (*pgstore.ReportRow, error) {
	return nil, nil
}
func (f *fakeMySQLShadow) ListReportShadows(context.Context, int, int) ([]pgstore.ReportRow, error) {
	return nil, nil
}
func (f *fakeMySQLShadow) GetReportShadow(context.Context, int64) (*pgstore.ReportRow, error) {
	return nil, nil
}
func (f *fakeMySQLShadow) SearchCallShadows(context.Context, pgstore.CallSearchQuery) ([]pgstore.ObservationRow, error) {
	return nil, nil
}
func (f *fakeMySQLShadow) TopErrorsShadow(context.Context, pgstore.TopErrorsQuery) (pgstore.TopErrorsResult, error) {
	return pgstore.TopErrorsResult{}, nil
}

func TestHealth_FutureMySQLShadowActive(t *testing.T) {
	svc := New(Deps{
		MySQLShadow: &fakeMySQLShadow{snap: mysqlshadow.Snapshot{
			Enabled:            true,
			TotalWrites:        7,
			TotalDeduped:       2,
			TotalWriteFailures: 1,
			LastErrorType:      "write_failed",
			WriteCounts: map[string]int64{
				"observations.insert": 2,
				"reports.insert":      3,
				"action_runs.create":  2,
			},
		}},
	})
	health := svc.Health(context.Background())

	if got := health.Sidecars["future_mysql_active"]; got != true {
		t.Fatalf("future_mysql_active=%v", got)
	}
	if got := health.Sidecars["future_sidecars_takeover"]; got != "structured_shadow_only" {
		t.Fatalf("future_sidecars_takeover=%v", got)
	}
	if got := health.Sidecars["future_storage_role"]; got != "structured_shadow_write" {
		t.Fatalf("future_storage_role=%v", got)
	}
	if got := health.Sidecars["future_mysql_shadow_writes"]; got != int64(7) {
		t.Fatalf("future_mysql_shadow_writes=%v", got)
	}
	if got := health.Sidecars["future_mysql_shadow_deduped"]; got != int64(2) {
		t.Fatalf("future_mysql_shadow_deduped=%v", got)
	}
	if got := health.Sidecars["future_mysql_shadow_event_writes"]; got != int64(5) {
		t.Fatalf("future_mysql_shadow_event_writes=%v", got)
	}
	if got := health.Sidecars["future_mysql_read_fallback_enabled"]; got != true {
		t.Fatalf("future_mysql_read_fallback_enabled=%v", got)
	}
	if got := health.Sidecars["future_mysql_read_mode"]; got != "fallback" {
		t.Fatalf("future_mysql_read_mode=%v", got)
	}
	if got := health.Sidecars["future_mysql_read_fallback_surfaces"]; got != "observations,reports,calls_search,top_errors" {
		t.Fatalf("future_mysql_read_fallback_surfaces=%v", got)
	}
	if got := health.Store["write_mysql_candidate"]; got != "observations.insert,reports.insert,check_runs.start,check_runs.finish,action_runs.create,action_runs.update,pr_runs.create,pr_runs.update" {
		t.Fatalf("write_mysql_candidate=%v", got)
	}
	if got := health.Store["read_mysql_candidate"]; got != "observations,reports,calls_search,top_errors" {
		t.Fatalf("read_mysql_candidate=%v", got)
	}
	if got := health.Sidecars["future_mysql_backfill_enabled"]; got != true {
		t.Fatalf("future_mysql_backfill_enabled=%v", got)
	}
}

func TestHealth_FutureKafkaMirrorActive(t *testing.T) {
	svc := New(Deps{
		KafkaMirror: &fakeKafkaMirror{snap: kafkafront.Snapshot{
			Enabled:            true,
			Mode:               "mirror_only",
			Topic:              "autoscribe_observations_v1",
			TotalWrites:        9,
			TotalWriteFailures: 1,
			LastErrorType:      "timeout",
		}},
	})
	health := svc.Health(context.Background())
	if got := health.Sidecars["future_kafka_active"]; got != true {
		t.Fatalf("future_kafka_active=%v", got)
	}
	if got := health.Sidecars["future_kafka_write_mode"]; got != "mirror_only" {
		t.Fatalf("future_kafka_write_mode=%v", got)
	}
	if got := health.Sidecars["future_kafka_topic"]; got != "autoscribe_observations_v1" {
		t.Fatalf("future_kafka_topic=%v", got)
	}
	if got := health.Sidecars["future_kafka_writes"]; got != int64(9) {
		t.Fatalf("future_kafka_writes=%v", got)
	}
	if got := health.Sidecars["future_kafka_write_failures"]; got != int64(1) {
		t.Fatalf("future_kafka_write_failures=%v", got)
	}
}

func TestHealth_FutureMySQLReadPrimaryVisible(t *testing.T) {
	t.Setenv("AUTO_SCRIBE_MYSQL_READ_MODE", "primary_prefer")
	svc := New(Deps{
		MySQLShadow: &fakeMySQLShadow{snap: mysqlshadow.Snapshot{Enabled: true}},
	})
	health := svc.Health(context.Background())
	if got := health.Sidecars["future_mysql_read_mode"]; got != "primary_prefer" {
		t.Fatalf("future_mysql_read_mode=%v", got)
	}
	if got := health.Sidecars["future_mysql_read_primary_active"]; got != true {
		t.Fatalf("future_mysql_read_primary_active=%v", got)
	}
}

func TestHealth_StartupErrorsVisible(t *testing.T) {
	svc := New(Deps{
		QueueStartErrorType:      "connect_failed",
		MySQLShadowInitErrorType: "tls_verify_failed",
	})
	health := svc.Health(context.Background())

	if got := health.Queue["start_error_type"]; got != "connect_failed" {
		t.Fatalf("queue.start_error_type=%v", got)
	}
	if got := health.Sidecars["future_mysql_shadow_init_error_type"]; got != "tls_verify_failed" {
		t.Fatalf("future_mysql_shadow_init_error_type=%v", got)
	}
}

func TestService_BackfillHelpersUseMySQLShadow(t *testing.T) {
	fake := &fakeMySQLShadow{}
	svc := New(Deps{MySQLShadow: fake})

	objType := "synthetic_step"
	objID := "trace-1"
	obsCount, err := svc.backfillObservationRows(context.Background(), []pgstore.ObservationRow{{
		ObservedAt: time.Now().UTC(),
		Severity:   "warning",
		Source:     "call/synthetic",
		Summary:    "synthetic failed",
		Details:    []byte(`{"error_type":"timeout"}`),
		ObjectType: &objType,
		ObjectID:   &objID,
		Tags:       []string{"call", "alert"},
	}})
	if err != nil {
		t.Fatalf("backfillObservationRows: %v", err)
	}
	reportCount, err := svc.backfillReportRows(context.Background(), []pgstore.ReportRow{{
		ID:        7,
		CreatedAt: time.Now().UTC(),
		Title:     "maintenance",
		Payload:   []byte(`{"ok":true}`),
	}}, time.Now().UTC().Add(-time.Hour))
	if err != nil {
		t.Fatalf("backfillReportRows: %v", err)
	}
	if obsCount != 1 || fake.obsWrites != 1 {
		t.Fatalf("obsCount=%d obsWrites=%d", obsCount, fake.obsWrites)
	}
	if reportCount != 1 || fake.reportWrites != 1 {
		t.Fatalf("reportCount=%d reportWrites=%d", reportCount, fake.reportWrites)
	}
}
