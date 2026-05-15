package redis

import (
	"context"

	goredis "github.com/redis/go-redis/v9"
)

func NewClient(cfg Config) (*goredis.Client, error) {
	opt, err := goredis.ParseURL(cfg.URL)
	if err != nil {
		return nil, err
	}

	opt.DialTimeout = cfg.DialTimeout
	opt.ReadTimeout = cfg.ReadTimeout
	opt.WriteTimeout = cfg.WriteTimeout
	if cfg.PoolSize != nil {
		opt.PoolSize = *cfg.PoolSize
	}
	if cfg.PoolTimeout != nil {
		opt.PoolTimeout = *cfg.PoolTimeout
	}
	if cfg.MinIdleConns != nil {
		opt.MinIdleConns = *cfg.MinIdleConns
	}
	if cfg.MaxActiveConns != nil {
		opt.MaxActiveConns = *cfg.MaxActiveConns
	}

	c := goredis.NewClient(opt)
	return c, nil
}

func Ping(ctx context.Context, c *goredis.Client) error {
	return c.Ping(ctx).Err()
}
