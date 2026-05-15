package postgres

import (
	"context"
	"net"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

func NewPool(ctx context.Context, cfg Config) (*pgxpool.Pool, error) {
	pcfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, err
	}

	pcfg.MaxConns = cfg.MaxConns
	pcfg.MinConns = cfg.MinConns
	pcfg.MaxConnLifetime = cfg.MaxConnLifetime
	pcfg.MaxConnIdleTime = cfg.MaxConnIdleTime
	if cfg.HealthCheckPeriod > 0 {
		pcfg.HealthCheckPeriod = cfg.HealthCheckPeriod
	}
	pcfg.ConnConfig.ConnectTimeout = cfg.ConnectTimeout
	if cfg.DialNetwork != "" {
		dialer := &net.Dialer{Timeout: cfg.ConnectTimeout}
		pcfg.ConnConfig.LookupFunc = func(ctx context.Context, host string) ([]string, error) {
			ipNet := ipNetworkForLookup(cfg.DialNetwork)
			if ipNet == "" {
				return net.DefaultResolver.LookupHost(ctx, host)
			}
			addrs, err := net.DefaultResolver.LookupIP(ctx, ipNet, host)
			if err != nil {
				return nil, err
			}
			out := make([]string, 0, len(addrs))
			for _, addr := range addrs {
				out = append(out, addr.String())
			}
			return out, nil
		}
		pcfg.ConnConfig.DialFunc = func(ctx context.Context, _, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			host = strings.Trim(host, "[]")
			return dialer.DialContext(ctx, cfg.DialNetwork, net.JoinHostPort(host, port))
		}
	}

	return pgxpool.NewWithConfig(ctx, pcfg)
}

func ipNetworkForLookup(dialNetwork string) string {
	switch strings.ToLower(strings.TrimSpace(dialNetwork)) {
	case "tcp4":
		return "ip4"
	case "tcp6":
		return "ip6"
	default:
		return ""
	}
}
