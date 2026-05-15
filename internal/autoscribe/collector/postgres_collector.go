package collector

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type PostgresCollector struct {
	name string
	pool *pgxpool.Pool

	pingEnabled bool
	warnPct     int
}

func NewPostgresCollector(pool *pgxpool.Pool) *PostgresCollector {
	return &PostgresCollector{
		name:        "pg",
		pool:        pool,
		pingEnabled: envBool("AUTO_SCRIBE_COLLECT_PG_PING", true),
		warnPct:     envIntClamp("AUTO_SCRIBE_COLLECT_PG_CONN_WARN_PCT", 80, 1, 100),
	}
}

func (c *PostgresCollector) Name() string {
	if c == nil {
		return "pg"
	}
	if strings.TrimSpace(c.name) == "" {
		return "pg"
	}
	return c.name
}

func (c *PostgresCollector) Collect(ctx context.Context) ([]Observation, error) {
	if c == nil || c.pool == nil {
		details, _ := json.Marshal(map[string]any{"configured": false})
		return []Observation{{
			Severity: "warning",
			Source:   "collector/pg",
			Summary:  "pg not configured",
			Details:  details,
			Tags:     []string{"alert"},
		}}, ErrNotConfigured
	}

	st := c.pool.Stat()
	pingOK := false
	var pingMS int64
	var pingErr error
	if c.pingEnabled {
		start := time.Now()
		pingErr = c.pool.Ping(ctx)
		pingMS = time.Since(start).Milliseconds()
		pingOK = pingErr == nil
	}

	maxConns := int64(st.MaxConns())
	acquired := int64(st.AcquiredConns())
	total := int64(st.TotalConns())
	idle := int64(st.IdleConns())

	usedPct := 0
	if maxConns > 0 {
		usedPct = int((acquired * 100) / maxConns)
	}

	sev := "info"
	sum := "pg ok"
	tags := []string{}
	if usedPct >= c.warnPct {
		sev = "warning"
		sum = "pg connection budget high"
		tags = append(tags, "alert")
	}
	if c.pingEnabled && !pingOK {
		sev = "warning"
		sum = "pg ping failed"
		tags = append(tags, "alert")
	}

	details, _ := json.Marshal(map[string]any{
		"configured":      true,
		"max_conns":       maxConns,
		"total_conns":     total,
		"acquired_conns":  acquired,
		"idle_conns":      idle,
		"acquired_pct":    usedPct,
		"ping_enabled":    c.pingEnabled,
		"ping_ok":         pingOK,
		"ping_ms":         pingMS,
		"error_type":      ClassifyError(pingErr),
		"error_fp":        fpIfErr(pingErr),
		"message_redact":  true,
		"ping_error_fp":   fpIfErr(pingErr),
		"ping_error_type": ClassifyError(pingErr),
	})

	obs := Observation{
		Severity: sev,
		Source:   "collector/pg",
		Summary:  sum,
		Details:  details,
		Tags:     tags,
	}

	if c.pingEnabled && pingErr != nil {
		return []Observation{obs}, pingErr
	}
	return []Observation{obs}, nil
}

func fpIfErr(err error) string {
	if err == nil {
		return ""
	}
	return Fingerprint(ClassifyError(err), sanitizeErr(err))
}

func sanitizeErr(err error) string {
	if err == nil {
		return ""
	}
	// Keep it deterministic and low-leak; do not include URLs/hosts in details.
	s := strings.TrimSpace(err.Error())
	s = strings.ReplaceAll(s, "\n", " ")
	s = strings.ReplaceAll(s, "\r", " ")
	if len(s) > 160 {
		s = s[:160]
	}
	return s
}
