package redis

import (
	"context"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

var renewLeaseScript = goredis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
  return redis.call("pexpire", KEYS[1], ARGV[2])
else
  return 0
end
`)

var releaseLeaseScript = goredis.NewScript(`
if redis.call("get", KEYS[1]) == ARGV[1] then
  return redis.call("del", KEYS[1])
else
  return 0
end
`)

func AcquireLease(ctx context.Context, c *goredis.Client, key, holder string, ttl time.Duration) (bool, error) {
	return c.SetNX(ctx, key, holder, ttl).Result()
}

func RenewLease(ctx context.Context, c *goredis.Client, key, holder string, ttl time.Duration) (bool, error) {
	ms := ttl.Milliseconds()
	if ms <= 0 {
		ms = 1
	}
	n, err := renewLeaseScript.Run(ctx, c, []string{key}, holder, ms).Int64()
	return n > 0, err
}

func ReleaseLease(ctx context.Context, c *goredis.Client, key, holder string) (bool, error) {
	n, err := releaseLeaseScript.Run(ctx, c, []string{key}, holder).Int64()
	return n > 0, err
}

type LeaseFailoverOptions struct {
	// When true, "unreachable primary+fallback" is treated as acquired (fail-open).
	FailOpenOnUnreachable bool
}

type LeaseAcquireDecision struct {
	Acquired bool
	Client   *goredis.Client
	Label    string
	Err      error
}

// AcquireLeaseWithFallback tries primary first, and falls back only when primary returns an error.
// When primary returns "ok=false, err=nil" (lock held), it MUST NOT fall back to avoid split-brain locks.
func AcquireLeaseWithFallback(
	ctx context.Context,
	primary *goredis.Client,
	fallback *goredis.Client,
	key string,
	holder string,
	ttl time.Duration,
	opts LeaseFailoverOptions,
) LeaseAcquireDecision {
	if primary == nil {
		if fallback == nil {
			return LeaseAcquireDecision{Acquired: opts.FailOpenOnUnreachable, Client: nil, Label: "none", Err: nil}
		}
		ok, err := AcquireLease(ctx, fallback, key, holder, ttl)
		if err != nil {
			return LeaseAcquireDecision{Acquired: opts.FailOpenOnUnreachable, Client: nil, Label: "none", Err: err}
		}
		return LeaseAcquireDecision{Acquired: ok, Client: fallback, Label: "fallback", Err: nil}
	}

	ok, err := AcquireLease(ctx, primary, key, holder, ttl)
	if err == nil {
		return LeaseAcquireDecision{Acquired: ok, Client: primary, Label: "primary", Err: nil}
	}

	if fallback == nil {
		return LeaseAcquireDecision{Acquired: opts.FailOpenOnUnreachable, Client: nil, Label: "none", Err: err}
	}

	ok2, err2 := AcquireLease(ctx, fallback, key, holder, ttl)
	if err2 != nil {
		return LeaseAcquireDecision{Acquired: opts.FailOpenOnUnreachable, Client: nil, Label: "none", Err: err2}
	}
	return LeaseAcquireDecision{Acquired: ok2, Client: fallback, Label: "fallback", Err: nil}
}
