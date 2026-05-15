package actions

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/authz"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/neon"
	"github.com/jackc/pgx/v5/pgxpool"
)

type neonPoolConfig struct {
	baseURL string
	apiKey  string
	orgID   string

	slotProject map[string]string

	budgetSeconds              int64
	timeLeftThresholdSeconds   int64
	fallbackRotateAfterSeconds int64
	cooldownSeconds            int64

	verifyObserveSeconds       int
	verifyOldMaxDeltaSeconds   int
	baselineStatementTimeoutMS int
	forceDurationMinutes       int
}

func neonPoolConfigFromEnv() neonPoolConfig {
	readSlot := func(slot string) string {
		key := "AUTO_SCRIBE_NEON_SLOT_" + strings.ToUpper(strings.TrimSpace(slot)) + "_PROJECT_ID"
		return strings.TrimSpace(os.Getenv(key))
	}
	return neonPoolConfig{
		baseURL: strings.TrimSpace(os.Getenv("AUTO_SCRIBE_NEON_BASE_URL")),
		apiKey:  strings.TrimSpace(os.Getenv("AUTO_SCRIBE_NEON_API_KEY")),
		orgID:   strings.TrimSpace(os.Getenv("AUTO_SCRIBE_NEON_ORG_ID")),
		slotProject: map[string]string{
			"pg1": readSlot("pg1"),
			"pg2": readSlot("pg2"),
			"pg3": readSlot("pg3"),
		},
		budgetSeconds:              int64(envIntClamp("AUTO_SCRIBE_NEON_BUDGET_SECONDS", 0, 0, 365*24*3600)),
		timeLeftThresholdSeconds:   int64(envIntClamp("AUTO_SCRIBE_NEON_ROTATE_TIME_LEFT_THRESHOLD_SECONDS", 6*3600, 0, 365*24*3600)),
		fallbackRotateAfterSeconds: int64(envIntClamp("AUTO_SCRIBE_NEON_ROTATE_FALLBACK_AFTER_SECONDS", 12*24*3600, 0, 365*24*3600)),
		cooldownSeconds:            int64(envIntClamp("AUTO_SCRIBE_NEON_COOLDOWN_SECONDS", 3600, 0, 365*24*3600)),
		verifyObserveSeconds:       envIntClamp("AUTO_SCRIBE_NEON_VERIFY_OBSERVE_SECONDS", 120, 0, 3600),
		verifyOldMaxDeltaSeconds:   envIntClamp("AUTO_SCRIBE_NEON_VERIFY_OLD_MAX_DELTA_SECONDS", 120, 0, 3600),
		baselineStatementTimeoutMS: envIntClamp("AUTO_SCRIBE_NEON_BASELINE_STATEMENT_TIMEOUT_MS", 90_000, 5_000, 25*60_000),
		forceDurationMinutes:       envIntClamp("AUTO_SCRIBE_NEON_FORCE_DURATION_MINUTES", 14*24*60, 5, 30*24*60),
	}
}

func (c neonPoolConfig) configuredSlots() []string {
	out := make([]string, 0, 3)
	for _, s := range []string{"pg1", "pg2", "pg3"} {
		if strings.TrimSpace(c.slotProject[s]) != "" {
			out = append(out, s)
		}
	}
	return out
}

func (c neonPoolConfig) neonClient() *neon.Client {
	timeoutMS := envIntClamp("AUTO_SCRIBE_NEON_TIMEOUT_MS", 6000, 250, 30000)
	return neon.NewClient(c.baseURL, c.apiKey, c.orgID, &http.Client{Timeout: time.Duration(timeoutMS) * time.Millisecond})
}

func (c neonPoolConfig) validForMetrics() error {
	if strings.TrimSpace(c.apiKey) == "" || strings.TrimSpace(c.orgID) == "" {
		return errors.New("neon_not_configured")
	}
	return nil
}

type upstreamPGStatus struct {
	Now          time.Time
	ActiveSlot   string
	LastSlot     string
	LastActiveAt *time.Time
	SwitchCount1h int
}

func fetchUpstreamPGStatus(ctx context.Context, c *upstreamClient) (upstreamPGStatus, error) {
	if c == nil {
		return upstreamPGStatus{}, errors.New("missing_upstream_client")
	}
	var raw struct {
		Now string `json:"now"`
		PG  struct {
			PGSlot           string  `json:"pg_slot"`
			PGLastActiveSlot *string `json:"pg_last_active_slot"`
			PGLastActiveAt   *string `json:"pg_last_active_at"`
			PGSwitchCount1h  int     `json:"pg_switch_count_1h"`
		} `json:"pg"`
	}
	_, err := c.getJSON(ctx, "ops/pg-rotation/status", &raw)
	if err != nil {
		return upstreamPGStatus{}, err
	}
	now := time.Now().UTC()
	if strings.TrimSpace(raw.Now) != "" {
		if t, err := time.Parse(time.RFC3339, strings.TrimSpace(raw.Now)); err == nil {
			now = t.UTC()
		}
	}
	out := upstreamPGStatus{
		Now:           now,
		ActiveSlot:    strings.ToLower(strings.TrimSpace(raw.PG.PGSlot)),
		SwitchCount1h: raw.PG.PGSwitchCount1h,
	}
	if raw.PG.PGLastActiveSlot != nil {
		out.LastSlot = strings.ToLower(strings.TrimSpace(*raw.PG.PGLastActiveSlot))
	}
	if raw.PG.PGLastActiveAt != nil {
		if t, err := time.Parse(time.RFC3339, strings.TrimSpace(*raw.PG.PGLastActiveAt)); err == nil {
			tt := t.UTC()
			out.LastActiveAt = &tt
		}
	}
	return out, nil
}

func planNeonPoolRotate(ctx context.Context, up UpstreamConfig, params map[string]any) (map[string]any, []string, []string, error) {
	cfg := neonPoolConfigFromEnv()
	slots := cfg.configuredSlots()
	if len(slots) < 2 {
		return nil, nil, nil, errors.New("neon_pool_mapping_incomplete")
	}

	c := newUpstreamClient(up)
	st, err := fetchUpstreamPGStatus(ctx, c)
	if err != nil {
		return nil, nil, nil, err
	}

	fromSlot := strings.ToLower(strings.TrimSpace(stringParam(params, "from_slot", "")))
	if fromSlot == "" {
		fromSlot = st.ActiveSlot
	}
	toSlot := strings.ToLower(strings.TrimSpace(stringParam(params, "to_slot", "")))
	if toSlot == "" {
		toSlot = strings.ToLower(strings.TrimSpace(stringParam(params, "slot", "")))
	}
	fallbackSlot := strings.ToLower(strings.TrimSpace(stringParam(params, "fallback_slot", "")))

	force := boolParam(params, "force", false)

	warnings := []string{}
	reasons := []string{}

	metricsOK := cfg.validForMetrics() == nil

	usage := map[string]neon.UsageInput{}
	if metricsOK {
		projects, err := cfg.neonClient().ListProjects(ctx)
		if err != nil {
			metricsOK = false
			warnings = append(warnings, "neon_metrics_unavailable")
		} else {
			projectByID := map[string]neon.Project{}
			for _, p := range projects {
				if strings.TrimSpace(p.ID) == "" {
					continue
				}
				projectByID[strings.TrimSpace(p.ID)] = p
			}
			for _, slot := range slots {
				pid := strings.TrimSpace(cfg.slotProject[slot])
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
		}
	} else {
		warnings = append(warnings, "neon_not_configured")
	}

	dec := neon.ComputePoolDecision(neon.DecisionInput{
		Now:                           st.Now,
		Slots:                         slots,
		ActiveSlot:                    fromSlot,
		LastActiveSlot:                st.LastSlot,
		LastActiveAt:                  st.LastActiveAt,
		BudgetSeconds:                 cfg.budgetSeconds,
		RotateTimeLeftThresholdSeconds: cfg.timeLeftThresholdSeconds,
		FallbackRotateAfterSeconds:    cfg.fallbackRotateAfterSeconds,
		CooldownSeconds:               cfg.cooldownSeconds,
		UsageBySlot:                   usage,
	})

	if toSlot == "" {
		toSlot = strings.ToLower(strings.TrimSpace(dec.SuggestedTarget))
	}
	if fallbackSlot == "" {
		fallbackSlot = strings.ToLower(strings.TrimSpace(dec.SuggestedFallback))
	}

	if toSlot == "" {
		return nil, warnings, reasons, errors.New("missing_target_slot")
	}
	if toSlot == fromSlot {
		return nil, warnings, reasons, errors.New("target_equals_source")
	}

	rotateNeeded := false
	if dec.Configured {
		rotateNeeded = dec.RotateNeeded
		reasons = append(reasons, dec.ReasonCodes...)
	}
	if force {
		rotateNeeded = true
		warnings = append(warnings, "force_enabled")
	}
	if !rotateNeeded {
		warnings = append(warnings, "rotation_not_needed")
	}

	if st.SwitchCount1h >= envIntClamp("AUTO_SCRIBE_NEON_SWITCH_COUNT_1H_WARN", 6, 0, 1000) {
		warnings = append(warnings, "switch_count_1h_high")
	}

	out := map[string]any{
		"from_slot": fromSlot,
		"to_slot":   toSlot,
		"fallback_slot": func() any {
			if fallbackSlot == "" || fallbackSlot == toSlot || fallbackSlot == fromSlot {
				return nil
			}
			return fallbackSlot
		}(),
		"rotate_needed": rotateNeeded,
		"cold_probe_policy": map[string]any{
			"cold":      "forbidden",
			"cooldown":  "forbidden",
			"exhausted": "forbidden",
		},
		"baseline": map[string]any{
			"statement_timeout_ms":            cfg.baselineStatementTimeoutMS,
			"oauth_merge":                     false,
			"oauth_merge_all_slots":           false,
			"oauth_purge_invalid_grant_dead":  false,
			"allow_stale_source":              false,
			"prepared_for_mode":               "current",
		},
		"force": map[string]any{
			"duration_minutes": cfg.forceDurationMinutes,
			"reason":           "auto_scribe_neon_pool_rotate",
			"apply_now":        boolParam(params, "apply_now", false),
			"restart_workers":  boolParam(params, "restart_workers", false),
		},
		"verify": map[string]any{
			"observe_seconds":            cfg.verifyObserveSeconds,
			"old_max_delta_seconds":      cfg.verifyOldMaxDeltaSeconds,
			"metrics_available":          metricsOK,
			"metrics_required_for_verify": false,
		},
		"decision":       dec,
		"target_redact":  true,
		"credential_redact": true,
	}

	return out, uniqueSortedStrings(warnings), uniqueSortedStrings(reasons), nil
}

func (e *Executor) executeNeonPoolRotate(ctx context.Context, actor authz.Actor, c *upstreamClient, plan Plan) (any, error) {
	if e == nil {
		return nil, errors.New("missing_executor")
	}
	if c == nil {
		return nil, errors.New("missing_upstream_client")
	}

	fromSlot := strings.ToLower(strings.TrimSpace(stringParam(plan.Params, "from_slot", "")))
	toSlot := strings.ToLower(strings.TrimSpace(stringParam(plan.Params, "to_slot", "")))
	fallbackSlot := strings.ToLower(strings.TrimSpace(stringParam(plan.Params, "fallback_slot", "")))
	if toSlot == "" {
		return nil, errors.New("missing_target_slot")
	}

	applyNow := boolParam(plan.Params, "apply_now", false)
	restartWorkers := boolParam(plan.Params, "restart_workers", false)
	if (applyNow || restartWorkers) && actor.Role < authz.RoleAdmin {
		return nil, errors.New("admin_required")
	}

	cfg := neonPoolConfigFromEnv()
	stmtTimeout := intParam(plan.Params, "statement_timeout_ms", cfg.baselineStatementTimeoutMS, 5_000, 25*60_000)
	durationMinutes := intParam(plan.Params, "duration_minutes", cfg.forceDurationMinutes, 5, 30*24*60)
	observeSec := intParam(plan.Params, "verify_observe_seconds", cfg.verifyObserveSeconds, 0, 3600)
	oldMaxDeltaSec := intParam(plan.Params, "verify_old_max_delta_seconds", cfg.verifyOldMaxDeltaSeconds, 0, 3600)
	reason := strings.TrimSpace(stringParam(plan.Params, "reason", "auto_scribe_neon_pool_rotate"))
	if reason == "" {
		reason = "auto_scribe_neon_pool_rotate"
	}

	lockKey := "as:action:" + ActionPGRotationNeonPoolRotate
	if e.store != nil && e.store.Pool() != nil {
		ok, unlock, err := tryAdvisoryLock(ctx, e.store.Pool(), lockKey)
		if err != nil {
			return nil, err
		}
		if !ok {
			_ = unlock()
			return map[string]any{"locked": false, "error_type": "lock_busy", "target_redact": true, "upstream_verified": false}, errors.New("lock_busy")
		}
		defer func() {
			_ = unlock()
		}()
	}

	// Snapshot Neon active_time (non-probing).
	metricsOK := cfg.validForMetrics() == nil
	before := map[string]int64{}
	if metricsOK {
		before = readActiveTimesBestEffort(ctx, cfg, []string{fromSlot, toSlot, fallbackSlot})
	}

	attempts := []map[string]any{}
	targets := []string{toSlot}
	if fallbackSlot != "" && fallbackSlot != toSlot {
		targets = append(targets, fallbackSlot)
	}

	var lastErr error
	for _, target := range targets {
		if strings.TrimSpace(target) == "" {
			continue
		}
		res, err := rotateOnce(ctx, actor, c, rotateOnceInput{
			FromSlot:                 fromSlot,
			ToSlot:                   target,
			StatementTimeoutMS:       stmtTimeout,
			ForceDurationMinutes:     durationMinutes,
			ForceReason:              reason,
			ApplyNow:                 applyNow,
			RestartWorkers:           restartWorkers,
			VerifyObserveSeconds:     observeSec,
			VerifyOldMaxDeltaSeconds: oldMaxDeltaSec,
			MetricsOK:                metricsOK,
			NeonBefore:               before,
			NeonCfg:                  cfg,
		})
		attempts = append(attempts, res)
		if err == nil {
			return map[string]any{
				"attempts":         attempts,
				"target_redact":    true,
				"credential_redact": true,
				"upstream_verified": true,
			}, nil
		}
		lastErr = err
	}

	// Best-effort rollback when we know source and had attempted force.
	if fromSlot != "" {
		_, _ = c.postJSON(ctx, "ops/pg-rotation/force", map[string]any{
			"slot":             fromSlot,
			"duration_minutes": 30,
			"reason":           "auto_scribe_neon_pool_rollback",
			"apply_now":        false,
			"restart_workers":  false,
		}, &map[string]any{})
	}

	if lastErr == nil {
		lastErr = errors.New("rotation_failed")
	}
	return map[string]any{
		"attempts":          attempts,
		"target_redact":     true,
		"credential_redact": true,
		"upstream_verified": false,
	}, lastErr
}

type rotateOnceInput struct {
	FromSlot string
	ToSlot   string

	StatementTimeoutMS int

	ForceDurationMinutes int
	ForceReason          string
	ApplyNow             bool
	RestartWorkers       bool

	VerifyObserveSeconds     int
	VerifyOldMaxDeltaSeconds int

	MetricsOK  bool
	NeonBefore map[string]int64
	NeonCfg    neonPoolConfig
}

func rotateOnce(ctx context.Context, actor authz.Actor, c *upstreamClient, in rotateOnceInput) (map[string]any, error) {
	from := strings.ToLower(strings.TrimSpace(in.FromSlot))
	to := strings.ToLower(strings.TrimSpace(in.ToSlot))
	if to == "" {
		return map[string]any{"ok": false, "error_type": "missing_target_slot", "target_redact": true, "upstream_verified": false}, errors.New("missing_target_slot")
	}
	if from == "" {
		// Derive from upstream if caller didn't provide.
		st, err := fetchUpstreamPGStatus(ctx, c)
		if err != nil {
			return map[string]any{"ok": false, "error_type": "upstream_status_failed", "target_redact": true, "upstream_verified": false}, err
		}
		from = st.ActiveSlot
	}
	if from == "" || from == to {
		return map[string]any{"ok": false, "error_type": "invalid_from_to", "target_redact": true, "upstream_verified": false}, errors.New("invalid_from_to")
	}

	migrateBody := map[string]any{
		"from_slot":                   from,
		"to_slot":                     to,
		"prepared_for_mode":           "current",
		"statement_timeout_ms":        in.StatementTimeoutMS,
		"oauth_merge":                 false,
		"oauth_merge_all_slots":       false,
		"oauth_purge_invalid_grant_dead": false,
		"allow_stale_source":          false,
	}
	var migrateResp map[string]any
	codeMig, err := c.postJSON(ctx, "ops/pg-rotation/migrate-baseline", migrateBody, &migrateResp)
	if err != nil {
		return map[string]any{
			"ok":                  false,
			"stage":               "migrate_baseline",
			"upstream_http_status": codeMig,
			"error_type":           classifyUpstreamErrType(err),
			"target_redact":        true,
			"upstream_verified":    false,
		}, err
	}

	// Minimal probe: only the standby target (never all slots).
	probeOK := (*bool)(nil)
	var probeResp map[string]any
	if envBool("AUTO_SCRIBE_NEON_PROBE_TARGET_AFTER_MIGRATE", true) {
		var raw map[string]any
		_, perr := c.getJSON(ctx, "ops/pg-rotation/probe?slot="+url.QueryEscape(to)+"&prepared=1&freshness=1", &raw)
		if perr == nil {
			probeResp = redactProbeResponse(raw)
			ok := extractProbeSlotOK(raw, to)
			probeOK = &ok
		}
	}

	forceBody := map[string]any{
		"slot":             to,
		"duration_minutes": in.ForceDurationMinutes,
		"reason":           strings.TrimSpace(in.ForceReason),
		"apply_now":        in.ApplyNow,
		"restart_workers":  in.RestartWorkers,
	}
	if (in.ApplyNow || in.RestartWorkers) && actor.Role < authz.RoleAdmin {
		return map[string]any{
			"ok":               false,
			"stage":            "force",
			"error_type":       "admin_required",
			"target_redact":    true,
			"upstream_verified": false,
		}, errors.New("admin_required")
	}

	var forceResp map[string]any
	codeForce, ferr := c.postJSON(ctx, "ops/pg-rotation/force", forceBody, &forceResp)
	if ferr != nil {
		return map[string]any{
			"ok":                  false,
			"stage":               "force",
			"upstream_http_status": codeForce,
			"error_type":           classifyUpstreamErrType(ferr),
			"target_redact":        true,
			"upstream_verified":    false,
		}, ferr
	}

	// Verify upstream force setting (non-probing).
	var after map[string]any
	_, _ = c.getJSON(ctx, "ops/pg-rotation/status", &after)
	afterRedacted := redactUpstreamStatus(after)

	forced := false
	if pg, ok := afterRedacted["pg"].(map[string]any); ok {
		if fa, ok := pg["pg_force_active"].(bool); ok && fa {
			if fs, ok := pg["pg_force_slot"].(string); ok && strings.ToLower(strings.TrimSpace(fs)) == to {
				forced = true
			}
		}
	}

	// Verify "old no longer used" via Neon active_time delta (best-effort).
	verify := map[string]any{
		"forced":    forced,
		"probe_ok":  probeOK,
		"metrics_ok": in.MetricsOK,
	}
	oldFreezeOK := (*bool)(nil)
	oldDelta := (*int64)(nil)
	if in.MetricsOK && in.VerifyObserveSeconds > 0 {
		select {
		case <-ctx.Done():
		case <-time.After(time.Duration(in.VerifyObserveSeconds) * time.Second):
		}
		afterTimes := readActiveTimesBestEffort(ctx, in.NeonCfg, []string{from, to})
		beforeFrom, hasBefore := in.NeonBefore[from]
		afterFrom, hasAfter := afterTimes[from]
		if hasBefore && hasAfter {
			delta := afterFrom - beforeFrom
			oldDelta = &delta
			ok := delta <= int64(in.VerifyOldMaxDeltaSeconds)
			oldFreezeOK = &ok
		}
	}
	verify["old_active_time_delta_seconds"] = oldDelta
	verify["old_freeze_ok"] = oldFreezeOK

	upstreamVerified := forced && (probeOK == nil || *probeOK) && (oldFreezeOK == nil || *oldFreezeOK)
	out := map[string]any{
		"ok":                  upstreamVerified,
		"from_slot":           from,
		"to_slot":             to,
		"migrate":             redactMigrateResponse(migrateResp),
		"probe":               probeResp,
		"force":               redactForceResponse(forceResp),
		"status_after":        afterRedacted,
		"verify":              verify,
		"target_redact":       true,
		"credential_redact":   true,
		"upstream_verified":   upstreamVerified,
	}

	if !upstreamVerified {
		return out, errors.New("verify_failed")
	}
	return out, nil
}

func classifyUpstreamErrType(err error) string {
	typ, _ := classifyUpstreamErr(err)
	if typ == "" {
		return "upstream_error"
	}
	return typ
}

func redactMigrateResponse(raw map[string]any) map[string]any {
	if raw == nil {
		return nil
	}
	out := map[string]any{}
	if v, ok := raw["ok"]; ok {
		out["ok"] = v
	}
	if v, ok := raw["now"]; ok {
		out["now"] = v
	}
	if mig, ok := raw["migration"].(map[string]any); ok {
		out["migration"] = keepKeys(mig, []string{"ok", "from_slot", "to_slot", "total_rows", "total_ms"})
	}
	out["target_redact"] = true
	return out
}

func redactForceResponse(raw map[string]any) map[string]any {
	if raw == nil {
		return nil
	}
	return map[string]any{
		"ok":           raw["ok"],
		"now":          raw["now"],
		"apply_now":    raw["apply_now"],
		"restart_workers": raw["restart_workers"],
		"target_redact": true,
	}
}

func redactProbeResponse(raw map[string]any) map[string]any {
	if raw == nil {
		return nil
	}
	out := map[string]any{}
	if v, ok := raw["ok"]; ok {
		out["ok"] = v
	}
	if v, ok := raw["now"]; ok {
		out["now"] = v
	}
	if v, ok := raw["probe_scope"]; ok {
		out["probe_scope"] = v
	}
	if slots, ok := raw["slots"].([]any); ok && len(slots) > 0 {
		out["slots"] = slots
	}
	out["target_redact"] = true
	return out
}

func extractProbeSlotOK(raw map[string]any, slot string) bool {
	slot = strings.ToLower(strings.TrimSpace(slot))
	if slot == "" {
		return false
	}
	items, ok := raw["slots"].([]any)
	if !ok {
		return false
	}
	for _, it := range items {
		m, ok := it.(map[string]any)
		if !ok {
			continue
		}
		s, _ := m["slot"].(string)
		if strings.ToLower(strings.TrimSpace(s)) != slot {
			continue
		}
		if conf, _ := m["configured"].(bool); !conf {
			return false
		}
		if ok, _ := m["ok"].(bool); ok {
			return true
		}
		return false
	}
	return false
}

func readActiveTimesBestEffort(ctx context.Context, cfg neonPoolConfig, slots []string) map[string]int64 {
	out := map[string]int64{}
	if cfg.validForMetrics() != nil {
		return out
	}

	slotSet := map[string]bool{}
	for _, s := range slots {
		ss := strings.ToLower(strings.TrimSpace(s))
		if ss == "" {
			continue
		}
		slotSet[ss] = true
	}
	if len(slotSet) == 0 {
		return out
	}

	projects, err := cfg.neonClient().ListProjects(ctx)
	if err != nil {
		return out
	}
	projectByID := map[string]neon.Project{}
	for _, p := range projects {
		if strings.TrimSpace(p.ID) == "" {
			continue
		}
		projectByID[strings.TrimSpace(p.ID)] = p
	}
	for slot := range slotSet {
		pid := strings.TrimSpace(cfg.slotProject[slot])
		if pid == "" {
			continue
		}
		p, ok := projectByID[pid]
		if !ok {
			continue
		}
		out[slot] = p.ActiveTime
	}
	return out
}

func tryAdvisoryLock(ctx context.Context, pool *pgxpool.Pool, key string) (bool, func() error, error) {
	if pool == nil {
		return true, func() error { return nil }, nil
	}
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return false, func() error { return nil }, err
	}
	lockID := advisoryLockID(key)
	var ok bool
	if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, lockID).Scan(&ok); err != nil {
		conn.Release()
		return false, func() error { return nil }, err
	}
	unlock := func() error {
		defer conn.Release()
		var unlocked bool
		_ = conn.QueryRow(ctx, `SELECT pg_advisory_unlock($1)`, lockID).Scan(&unlocked)
		return nil
	}
	return ok, unlock, nil
}

func advisoryLockID(key string) int64 {
	sum := sha256.Sum256([]byte(strings.TrimSpace(key)))
	v := binary.BigEndian.Uint64(sum[:8])
	// keep it positive to avoid driver int64 edge cases
	return int64(v & 0x7fffffffffffffff)
}

func envBool(key string, fallback bool) bool {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	if raw == "" {
		return fallback
	}
	return raw == "1" || raw == "true" || raw == "yes" || raw == "y" || raw == "on"
}

func uniqueSortedStrings(in []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}
