package queue

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

type Task struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	CreatedAt string          `json:"created_at"`
	Payload   json.RawMessage `json:"payload,omitempty"`
}

type Options struct {
	ListKey      string
	DedupePrefix string
	DedupeTTL    time.Duration
}

type RedisQueue struct {
	c *goredis.Client

	listKey      string
	dedupePrefix string
	dedupeTTL    time.Duration
}

func NewRedisQueue(c *goredis.Client, opt Options) *RedisQueue {
	listKey := strings.TrimSpace(opt.ListKey)
	if listKey == "" {
		listKey = "as:queue"
	}
	pfx := strings.TrimSpace(opt.DedupePrefix)
	if pfx == "" {
		pfx = "as:queue:dedupe:"
	}
	ttl := opt.DedupeTTL
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	return &RedisQueue{
		c:            c,
		listKey:      listKey,
		dedupePrefix: pfx,
		dedupeTTL:    ttl,
	}
}

func (q *RedisQueue) Enqueue(ctx context.Context, t Task) (bool, error) {
	if q == nil || q.c == nil {
		return false, errors.New("redis client not configured")
	}
	id := strings.TrimSpace(t.ID)
	typ := strings.TrimSpace(t.Type)
	if id == "" || typ == "" {
		return false, errors.New("task id/type is required")
	}
	if strings.TrimSpace(t.CreatedAt) == "" {
		t.CreatedAt = time.Now().UTC().Format(time.RFC3339)
	}

	dedupeKey := q.dedupePrefix + id
	ok, err := q.c.SetNX(ctx, dedupeKey, t.CreatedAt, q.dedupeTTL).Result()
	if err != nil {
		return false, err
	}
	if !ok {
		return false, nil
	}

	b, err := json.Marshal(t)
	if err != nil {
		_, _ = q.c.Del(ctx, dedupeKey).Result()
		return false, err
	}
	if err := q.c.LPush(ctx, q.listKey, string(b)).Err(); err != nil {
		_, _ = q.c.Del(ctx, dedupeKey).Result()
		return false, err
	}
	return true, nil
}

func (q *RedisQueue) Dequeue(ctx context.Context) (*Task, bool, error) {
	if q == nil || q.c == nil {
		return nil, false, errors.New("redis client not configured")
	}
	raw, err := q.c.RPop(ctx, q.listKey).Result()
	if err != nil {
		if errors.Is(err, goredis.Nil) {
			return nil, false, nil
		}
		return nil, false, err
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, false, nil
	}
	var t Task
	if err := json.Unmarshal([]byte(raw), &t); err != nil {
		return nil, false, err
	}
	return &t, true, nil
}

