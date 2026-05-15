package collector

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/neon"
)

type NeonPoolCollector struct {
	enabled bool

	baseURL string
	apiKey  string
	orgID   string

	slotProject map[string]string

	budgetSeconds                 int64
	rotateTimeLeftThresholdSecond int64
	fallbackRotateAfterSeconds    int64
	cooldownSeconds               int64
}

func NewNeonPoolCollector() *NeonPoolCollector {
	readSlot := func(slot string) string {
		key := "AUTO_SCRIBE_NEON_SLOT_" + strings.ToUpper(strings.TrimSpace(slot)) + "_PROJECT_ID"
		return strings.TrimSpace(os.Getenv(key))
	}
	return &NeonPoolCollector{
		enabled: envBool("AUTO_SCRIBE_NEON_POOL_ENABLED", false),
		baseURL: strings.TrimSpace(os.Getenv("AUTO_SCRIBE_NEON_BASE_URL")),
		apiKey:  strings.TrimSpace(os.Getenv("AUTO_SCRIBE_NEON_API_KEY")),
		orgID:   strings.TrimSpace(os.Getenv("AUTO_SCRIBE_NEON_ORG_ID")),
		slotProject: map[string]string{
			"pg1": readSlot("pg1"),
			"pg2": readSlot("pg2"),
			"pg3": readSlot("pg3"),
		},
		budgetSeconds:                 int64(envIntClamp("AUTO_SCRIBE_NEON_BUDGET_SECONDS", 0, 0, 365*24*3600)),
		rotateTimeLeftThresholdSecond: int64(envIntClamp("AUTO_SCRIBE_NEON_ROTATE_TIME_LEFT_THRESHOLD_SECONDS", 6*3600, 0, 365*24*3600)),
		fallbackRotateAfterSeconds:    int64(envIntClamp("AUTO_SCRIBE_NEON_ROTATE_FALLBACK_AFTER_SECONDS", 12*24*3600, 0, 365*24*3600)),
		cooldownSeconds:               int64(envIntClamp("AUTO_SCRIBE_NEON_COOLDOWN_SECONDS", 3600, 0, 365*24*3600)),
	}
}

func (c *NeonPoolCollector) Name() string {
	return "neon_pool"
}

func (c *NeonPoolCollector) Collect(ctx context.Context) ([]Observation, error) {
	if c == nil || !c.enabled {
		return nil, nil
	}
	if strings.TrimSpace(c.apiKey) == "" || strings.TrimSpace(c.orgID) == "" {
		details, _ := json.Marshal(map[string]any{
			"configured":    false,
			"error_type":    "missing_neon_credentials",
			"target_redact": true,
		})
		return []Observation{{
			Severity: "warning",
			Source:   "collector/neon_pool",
			Summary:  "neon pool not configured",
			Details:  details,
			Tags:     []string{"alert"},
		}}, ErrNotConfigured
	}

	slots := make([]string, 0, 3)
	for _, s := range []string{"pg1", "pg2", "pg3"} {
		if strings.TrimSpace(c.slotProject[s]) != "" {
			slots = append(slots, s)
		}
	}
	if len(slots) < 2 {
		details, _ := json.Marshal(map[string]any{
			"configured":        false,
			"configured_slots":  len(slots),
			"min_required":      2,
			"error_type":        "missing_slot_project_mapping",
			"mapping_redacted":  true,
			"target_redact":     true,
			"credential_redact": true,
		})
		return []Observation{{
			Severity: "warning",
			Source:   "collector/neon_pool",
			Summary:  "neon pool mapping incomplete",
			Details:  details,
			Tags:     []string{"alert"},
		}}, ErrNotConfigured
	}

	up, err := fetchUpstreamPGRotationStatus(ctx)
	if err != nil {
		details, _ := json.Marshal(map[string]any{
			"configured":    true,
			"ok":            false,
			"error_type":    ClassifyError(err),
			"error_fp":      Fingerprint(ClassifyError(err), sanitizeErr(err)),
			"target_redact": true,
		})
		return []Observation{{
			Severity: "warning",
			Source:   "collector/neon_pool",
			Summary:  "upstream pg status failed",
			Details:  details,
			Tags:     []string{"alert"},
		}}, err
	}

	clientTimeoutMS := envIntClamp("AUTO_SCRIBE_NEON_TIMEOUT_MS", 6000, 250, 30000)
	neonClient := neon.NewClient(c.baseURL, c.apiKey, c.orgID, &http.Client{Timeout: time.Duration(clientTimeoutMS) * time.Millisecond})
	projects, err := neonClient.ListProjects(ctx)
	if err != nil {
		details, _ := json.Marshal(map[string]any{
			"configured":    true,
			"ok":            false,
			"error_type":    ClassifyError(err),
			"error_fp":      Fingerprint(ClassifyError(err), sanitizeErr(err)),
			"target_redact": true,
		})
		return []Observation{{
			Severity: "warning",
			Source:   "collector/neon_pool",
			Summary:  "neon api failed",
			Details:  details,
			Tags:     []string{"alert"},
		}}, err
	}

	projectByID := map[string]neon.Project{}
	for _, p := range projects {
		if strings.TrimSpace(p.ID) == "" {
			continue
		}
		projectByID[strings.TrimSpace(p.ID)] = p
	}

	usage := map[string]neon.UsageInput{}
	for _, slot := range slots {
		pid := strings.TrimSpace(c.slotProject[slot])
		if pid == "" {
			continue
		}
		p, ok := projectByID[pid]
		if !ok {
			continue
		}
		usage[slot] = neon.UsageInput{
			ActiveTimeSeconds: p.ActiveTime,
			QuotaResetAt:      strings.TrimSpace(p.QuotaResetAt),
		}
	}

	dec := neon.ComputePoolDecision(neon.DecisionInput{
		Now:                           time.Now(),
		Slots:                         slots,
		ActiveSlot:                    up.ActiveSlot,
		LastActiveSlot:                up.LastActiveSlot,
		LastActiveAt:                  up.LastActiveAt,
		BudgetSeconds:                 c.budgetSeconds,
		RotateTimeLeftThresholdSeconds: c.rotateTimeLeftThresholdSecond,
		FallbackRotateAfterSeconds:    c.fallbackRotateAfterSeconds,
		CooldownSeconds:               c.cooldownSeconds,
		UsageBySlot:                   usage,
	})

	sev := "info"
	sum := "neon pool ok"
	tags := []string{}
	if dec.RotateNeeded || anyUnconfigured(dec.Slots) {
		sev = "warning"
		sum = "neon pool attention needed"
		tags = append(tags, "alert")
	}

	details, _ := json.Marshal(map[string]any{
		"configured":        true,
		"decision":          dec,
		"cold_probe_policy": "forbidden",
		"target_redact":     true,
		"credential_redact": true,
	})

	return []Observation{{
		Severity: sev,
		Source:   "collector/neon_pool",
		Summary:  sum,
		Details:  details,
		Tags:     tags,
	}}, nil
}

type upstreamStatus struct {
	ActiveSlot     string
	LastActiveSlot string
	LastActiveAt   *time.Time
}

func fetchUpstreamPGRotationStatus(ctx context.Context) (upstreamStatus, error) {
	base := strings.TrimRight(strings.TrimSpace(os.Getenv("AUTO_SCRIBE_UPSTREAM_OPS_BASE_URL")), "/")
	key := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_UPSTREAM_ADMIN_KEY"))
	if base == "" || key == "" {
		return upstreamStatus{}, ErrNotConfigured
	}
	if _, err := url.Parse(base); err != nil {
		return upstreamStatus{}, errors.New("upstream_base_url_invalid")
	}

	timeoutMS := envIntClamp("AUTO_SCRIBE_UPSTREAM_TIMEOUT_MS", 4000, 250, 60000)
	httpClient := &http.Client{Timeout: time.Duration(timeoutMS) * time.Millisecond}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/ops/pg-rotation/status", nil)
	if err != nil {
		return upstreamStatus{}, err
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Accept", "application/json")

	res, err := httpClient.Do(req)
	if err != nil {
		return upstreamStatus{}, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return upstreamStatus{}, errors.New("upstream_http_" + strconvItoa(res.StatusCode))
	}

	var parsed struct {
		PG struct {
			PGSlot           string  `json:"pg_slot"`
			PGLastActiveSlot *string `json:"pg_last_active_slot"`
			PGLastActiveAt   *string `json:"pg_last_active_at"`
		} `json:"pg"`
	}
	if err := json.NewDecoder(res.Body).Decode(&parsed); err != nil {
		return upstreamStatus{}, errors.New("upstream_decode_failed")
	}

	out := upstreamStatus{
		ActiveSlot: strings.ToLower(strings.TrimSpace(parsed.PG.PGSlot)),
	}
	if parsed.PG.PGLastActiveSlot != nil {
		out.LastActiveSlot = strings.ToLower(strings.TrimSpace(*parsed.PG.PGLastActiveSlot))
	}
	if parsed.PG.PGLastActiveAt != nil {
		if t, err := time.Parse(time.RFC3339, strings.TrimSpace(*parsed.PG.PGLastActiveAt)); err == nil {
			tt := t.UTC()
			out.LastActiveAt = &tt
		}
	}
	return out, nil
}

func anyUnconfigured(slots []neon.SlotUsage) bool {
	for _, s := range slots {
		if !s.Configured {
			return true
		}
	}
	return false
}

func strconvItoa(n int) string {
	// local helper to avoid importing strconv in multiple collectors
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [16]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

