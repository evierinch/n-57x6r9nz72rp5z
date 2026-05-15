package collector

import (
	"context"
	"testing"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

func TestQueueBacklogCollector_Thresholds(t *testing.T) {
	mr := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	t.Setenv("AUTO_SCRIBE_QUEUE_LIST_KEY", "as:queue")
	t.Setenv("AUTO_SCRIBE_QUEUE_BACKLOG_WARN", "2")
	t.Setenv("AUTO_SCRIBE_QUEUE_BACKLOG_CRIT", "3")

	c := NewQueueBacklogCollector(client)

	obs0, err0 := c.Collect(context.Background())
	if err0 != nil {
		t.Fatalf("expected nil err, got %v", err0)
	}
	if len(obs0) != 1 || obs0[0].Severity != "info" {
		t.Fatalf("expected info observation")
	}

	_ = client.LPush(context.Background(), "as:queue", "t1").Err()
	_ = client.LPush(context.Background(), "as:queue", "t2").Err()
	obs1, err1 := c.Collect(context.Background())
	if err1 != nil {
		t.Fatalf("expected nil err, got %v", err1)
	}
	if len(obs1) != 1 || obs1[0].Severity != "warning" {
		t.Fatalf("expected warning on warn threshold")
	}

	_ = client.LPush(context.Background(), "as:queue", "t3").Err()
	obs2, err2 := c.Collect(context.Background())
	if err2 != nil {
		t.Fatalf("expected nil err, got %v", err2)
	}
	if len(obs2) != 1 || obs2[0].Severity != "warning" {
		t.Fatalf("expected warning on crit threshold")
	}
}
