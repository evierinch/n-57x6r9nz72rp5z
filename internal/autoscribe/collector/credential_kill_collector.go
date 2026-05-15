package collector

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// CredentialKillCollector monitors credential_kill_log and credential_call_error_log
// for rapid diagnosis and stop-bleeding.
type CredentialKillCollector struct {
	pool *pgxpool.Pool
}

func NewCredentialKillCollector(pool *pgxpool.Pool) *CredentialKillCollector {
	return &CredentialKillCollector{pool: pool}
}

func (c *CredentialKillCollector) Name() string { return "credential_kill" }

func (c *CredentialKillCollector) Collect(ctx context.Context) ([]Observation, error) {
	if c.pool == nil {
		return nil, nil
	}

	var obs []Observation

	// 1. Detect users approaching poison threshold (2+ unique kills in 24h)
	poisonRows, err := c.pool.Query(ctx, `
SELECT api_key_id, COUNT(DISTINCT origin_key) AS kill_count
FROM credential_kill_log
WHERE created_at >= NOW() - INTERVAL '24 hours'
GROUP BY api_key_id
HAVING COUNT(DISTINCT origin_key) >= 2
ORDER BY kill_count DESC
LIMIT 20
`)
	if err == nil {
		defer poisonRows.Close()
		for poisonRows.Next() {
			var apiKeyID int64
			var killCount int
			if err := poisonRows.Scan(&apiKeyID, &killCount); err != nil {
				continue
			}
			severity := "warn"
			if killCount >= 3 {
				severity = "error"
			}
			details, _ := json.Marshal(map[string]any{
				"api_key_id": apiKeyID,
				"kill_count": killCount,
				"window":     "24h",
			})
			objType := "api_key"
			objID := fmt.Sprintf("%d", apiKeyID)
			obs = append(obs, Observation{
				Severity:   severity,
				Source:     "credentials/kill_guard",
				Summary:    fmt.Sprintf("API key %d killed %d unique credential sources in 24h", apiKeyID, killCount),
				Details:    details,
				ObjectType: &objType,
				ObjectID:   &objID,
				Tags:       []string{"alert", "credentials", "poison"},
			})
		}
	}

	// 2. Detect new/unknown error patterns in credential_call_error_log (KYC, new ban types)
	patternRows, err := c.pool.Query(ctx, `
SELECT
  upstream_status,
  error_type,
  LEFT(error_message, 200) AS msg_snippet,
  COUNT(*) AS hit_count,
  COUNT(DISTINCT origin_key) AS affected_origins
FROM credential_call_error_log
WHERE created_at >= NOW() - INTERVAL '1 hour'
  AND error_type NOT IN ('RATE_LIMIT', 'SERVER')
GROUP BY upstream_status, error_type, LEFT(error_message, 200)
HAVING COUNT(*) >= 3
ORDER BY hit_count DESC
LIMIT 10
`)
	if err == nil {
		defer patternRows.Close()
		for patternRows.Next() {
			var status, hitCount, affectedOrigins int
			var errType, msgSnippet string
			if err := patternRows.Scan(&status, &errType, &msgSnippet, &hitCount, &affectedOrigins); err != nil {
				continue
			}
			severity := "info"
			if affectedOrigins >= 3 {
				severity = "error"
			} else if hitCount >= 5 {
				severity = "warn"
			}
			details, _ := json.Marshal(map[string]any{
				"upstream_status":  status,
				"error_type":      errType,
				"message_snippet": strings.TrimSpace(msgSnippet),
				"hit_count":       hitCount,
				"affected_origins": affectedOrigins,
				"window":          "1h",
			})
			obs = append(obs, Observation{
				Severity: severity,
				Source:   "credentials/error_pattern",
				Summary:  fmt.Sprintf("Credential error pattern: %s (status %d) x%d, %d origins affected", errType, status, hitCount, affectedOrigins),
				Details:  details,
				Tags:     []string{"credentials", "pattern"},
			})
		}
	}

	// 3. Overall credential health snapshot (last hour)
	var totalErrors, authErrors, killEvents int
	_ = c.pool.QueryRow(ctx, `SELECT COUNT(*) FROM credential_call_error_log WHERE created_at >= NOW() - INTERVAL '1 hour'`).Scan(&totalErrors)
	_ = c.pool.QueryRow(ctx, `SELECT COUNT(*) FROM credential_call_error_log WHERE created_at >= NOW() - INTERVAL '1 hour' AND error_type = 'AUTH'`).Scan(&authErrors)
	_ = c.pool.QueryRow(ctx, `SELECT COUNT(*) FROM credential_kill_log WHERE created_at >= NOW() - INTERVAL '1 hour'`).Scan(&killEvents)

	if totalErrors > 0 || killEvents > 0 {
		severity := "info"
		if killEvents >= 3 || authErrors >= 10 {
			severity = "warn"
		}
		details, _ := json.Marshal(map[string]any{
			"total_errors": totalErrors,
			"auth_errors":  authErrors,
			"kill_events":  killEvents,
			"window":       "1h",
			"collected_at": time.Now().UTC().Format(time.RFC3339),
		})
		obs = append(obs, Observation{
			Severity: severity,
			Source:   "credentials/health_snapshot",
			Summary:  fmt.Sprintf("Credential health: %d errors (%d auth), %d kills in last hour", totalErrors, authErrors, killEvents),
			Details:  details,
			Tags:     []string{"credentials", "health"},
		})
	}

	return obs, nil
}
