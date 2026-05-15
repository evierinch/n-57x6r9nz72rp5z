package collector

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

type ValkeyCollector struct {
	client *goredis.Client
}

func NewValkeyCollector(client *goredis.Client) *ValkeyCollector {
	return &ValkeyCollector{client: client}
}

func (c *ValkeyCollector) Name() string {
	return "valkey"
}

func (c *ValkeyCollector) Collect(ctx context.Context) ([]Observation, error) {
	if c == nil || c.client == nil {
		details, _ := json.Marshal(map[string]any{"configured": false})
		return []Observation{{
			Severity: "warning",
			Source:   "collector/valkey",
			Summary:  "valkey not configured",
			Details:  details,
			Tags:     []string{"alert"},
		}}, ErrNotConfigured
	}

	start := time.Now()
	err := c.client.Ping(ctx).Err()
	pingMS := time.Since(start).Milliseconds()

	sev := "info"
	sum := "valkey ok"
	tags := []string{}
	if err != nil {
		sev = "warning"
		sum = "valkey ping failed"
		tags = append(tags, "alert")
	}

	ps := c.client.PoolStats()
	if ps == nil {
		ps = &goredis.PoolStats{}
	}
	details, _ := json.Marshal(map[string]any{
		"configured":     true,
		"ping_ms":        pingMS,
		"ping_ok":        err == nil,
		"error_type":     ClassifyError(err),
		"error_fp":       fpIfErr(err),
		"message_redact": true,
		"pool": map[string]any{
			"hits":        ps.Hits,
			"misses":      ps.Misses,
			"timeouts":    ps.Timeouts,
			"total_conns": ps.TotalConns,
			"idle_conns":  ps.IdleConns,
			"stale_conns": ps.StaleConns,
		},
	})

	// Keep error return so runner can mark this collector as failed, but do not leak
	// internals in details beyond a fingerprint.
	if err != nil {
		details, _ = json.Marshal(map[string]any{
			"configured":       true,
			"ping_ms":          pingMS,
			"ping_ok":          false,
			"error_type":       ClassifyError(err),
			"error_fp":         fpIfErr(err),
			"message_redact":   true,
			"ping_error_type":  ClassifyError(err),
			"ping_error_fp":    Fingerprint(ClassifyError(err), strings.TrimSpace(err.Error())),
			"pool_total_conns": ps.TotalConns,
			"pool_idle_conns":  ps.IdleConns,
		})
	}

	return []Observation{{
		Severity: sev,
		Source:   "collector/valkey",
		Summary:  sum,
		Details:  details,
		Tags:     tags,
	}}, err
}
