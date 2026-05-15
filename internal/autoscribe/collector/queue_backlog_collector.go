package collector

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

type QueueBacklogCollector struct {
	client  *goredis.Client
	listKey string
}

func NewQueueBacklogCollector(client *goredis.Client) *QueueBacklogCollector {
	key := strings.TrimSpace(getenv("AUTO_SCRIBE_QUEUE_LIST_KEY"))
	if key == "" {
		key = "as:queue"
	}
	return &QueueBacklogCollector{
		client:  client,
		listKey: key,
	}
}

func (c *QueueBacklogCollector) Name() string { return "queue" }

func (c *QueueBacklogCollector) Collect(ctx context.Context) ([]Observation, error) {
	if c == nil || c.client == nil {
		details, _ := json.Marshal(map[string]any{"configured": false})
		return []Observation{{
			Severity: "info",
			Source:   "collector/queue",
			Summary:  "queue not configured",
			Details:  details,
		}}, nil
	}

	warnN := envIntClamp("AUTO_SCRIBE_QUEUE_BACKLOG_WARN", 50, 1, 1000000)
	critN := envIntClamp("AUTO_SCRIBE_QUEUE_BACKLOG_CRIT", 200, warnN, 1000000)

	start := time.Now()
	n, err := c.client.LLen(ctx, c.listKey).Result()
	dur := time.Since(start)

	sev := "info"
	sum := "queue ok"
	tags := []string{}
	switch {
	case err != nil:
		sev = "warning"
		sum = "queue backlog check failed"
		tags = append(tags, "alert")
	case n >= int64(critN):
		sev = "warning"
		sum = "queue backlog critical"
		tags = append(tags, "alert")
	case n >= int64(warnN):
		sev = "warning"
		sum = "queue backlog high"
		tags = append(tags, "alert")
	}

	details, _ := json.Marshal(map[string]any{
		"configured":     true,
		"list_key":       c.listKey,
		"backlog":        n,
		"warn_threshold": warnN,
		"crit_threshold": critN,
		"duration_ms":    dur.Milliseconds(),
		"error_type":     ClassifyError(err),
		"error_fp":       fpIfErr(err),
		"target_redact":  true,
	})
	return []Observation{{
		Severity: sev,
		Source:   "collector/queue",
		Summary:  sum,
		Details:  details,
		Tags:     tags,
	}}, err
}
