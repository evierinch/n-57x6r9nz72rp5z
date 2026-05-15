package service

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/collector"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/queue"
	goredis "github.com/redis/go-redis/v9"
)

type staticCollector struct{}

func (staticCollector) Name() string { return "static" }

func (staticCollector) Collect(ctx context.Context) ([]collector.Observation, error) {
	return []collector.Observation{{
		Severity: "info",
		Source:   "test/static",
		Summary:  "ok",
		Details:  []byte(`{"ok":true}`),
	}}, nil
}

func TestWorker_RunCollectors_EnqueueDedupeAndLease(t *testing.T) {
	t.Setenv("AUTO_SCRIBE_COLLECT_INTERVAL_SECONDS", "60")
	t.Setenv("AUTO_SCRIBE_COLLECT_LEASE_ENABLED", "true")
	t.Setenv("AUTO_SCRIBE_COLLECT_LEASE_TTL_SECONDS", "60")
	t.Setenv("AUTO_SCRIBE_WORKER_ID", "test-worker")

	mr := miniredis.RunT(t)
	rc := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rc.Close() })

	q := queue.NewRedisQueue(rc, queue.Options{})
	svc := New(Deps{RedisClient: rc, Queue: q})
	// Keep the collector set deterministic.
	reg := collector.NewRegistry()
	_ = reg.Register(staticCollector{})
	svc.collectors = reg
	svc.collectorRunner = collector.NewRunner(collector.Config{Timeout: time.Second, MaxConcurrency: 1})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	svc.runCollectors(ctx)
	n, err := rc.LLen(ctx, "as:queue").Result()
	if err != nil {
		t.Fatalf("llen: %v", err)
	}
	if n != 1 {
		t.Fatalf("expected queue len=1 after first run, got %d", n)
	}

	svc.runCollectors(ctx)
	n2, err := rc.LLen(ctx, "as:queue").Result()
	if err != nil {
		t.Fatalf("llen2: %v", err)
	}
	if n2 != 1 {
		t.Fatalf("expected queue len still=1 after second run (lease/dedupe), got %d", n2)
	}

	keys, _ := rc.Keys(ctx, "as:lease:collectors:v1:*").Result()
	if len(keys) == 0 {
		t.Fatalf("expected lease key present")
	}

	task, ok, err := q.Dequeue(ctx)
	if err != nil {
		t.Fatalf("dequeue: %v", err)
	}
	if !ok || task == nil {
		t.Fatalf("expected task dequeued")
	}
	if task.Type != collectorsBatchTypeV1 {
		t.Fatalf("expected type %q, got %q", collectorsBatchTypeV1, task.Type)
	}

	var batch collectorsBatchV1
	if err := json.Unmarshal(task.Payload, &batch); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if batch.Version != 1 {
		t.Fatalf("expected version=1, got %d", batch.Version)
	}
	if batch.WorkerID != "test-worker" {
		t.Fatalf("expected worker_id=%q, got %q", "test-worker", batch.WorkerID)
	}
	if len(batch.Results) != 1 || batch.Results[0].Name != "static" {
		t.Fatalf("unexpected results: %#v", batch.Results)
	}
	if len(batch.Results[0].Observations) != 1 || batch.Results[0].Observations[0].Source != "test/static" {
		t.Fatalf("unexpected observations: %#v", batch.Results[0].Observations)
	}
}
