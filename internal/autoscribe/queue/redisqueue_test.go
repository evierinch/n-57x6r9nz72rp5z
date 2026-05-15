package queue

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

func TestRedisQueue_EnqueueDedupeDequeue(t *testing.T) {
	mr := miniredis.RunT(t)
	c := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = c.Close() })

	q := NewRedisQueue(c, Options{DedupeTTL: 5 * time.Minute})
	ctx := context.Background()

	ok, err := q.Enqueue(ctx, Task{ID: "t1", Type: "check", Payload: []byte(`{"x":1}`)})
	if err != nil || !ok {
		t.Fatalf("enqueue1 ok=%v err=%v", ok, err)
	}

	ok, err = q.Enqueue(ctx, Task{ID: "t1", Type: "check"})
	if err != nil {
		t.Fatalf("enqueue2 err=%v", err)
	}
	if ok {
		t.Fatalf("expected dedupe to prevent enqueue")
	}

	task, has, err := q.Dequeue(ctx)
	if err != nil || !has || task == nil {
		t.Fatalf("dequeue has=%v task=%v err=%v", has, task, err)
	}
	if task.ID != "t1" || task.Type != "check" {
		t.Fatalf("unexpected task: %+v", *task)
	}
}

