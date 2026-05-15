package collector

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

func TestValkeyCollector_PingOKAndFailure(t *testing.T) {
	mr := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	c := NewValkeyCollector(client)
	obs, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("expected nil err, got %v", err)
	}
	if len(obs) != 1 || obs[0].Severity != "info" {
		t.Fatalf("expected info observation")
	}

	mr.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	obs2, err2 := c.Collect(ctx)
	if err2 == nil {
		t.Fatalf("expected err")
	}
	if len(obs2) != 1 || obs2[0].Severity != "warning" {
		t.Fatalf("expected warning observation")
	}
}
