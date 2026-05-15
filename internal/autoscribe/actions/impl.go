package actions

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/authz"
)

func planForceRecommended(ctx context.Context, up UpstreamConfig, params map[string]any) (string, []string, error) {
	if raw, ok := params["slot"]; ok && raw != nil {
		if s, ok := raw.(string); ok && strings.TrimSpace(s) != "" {
			slot := strings.ToLower(strings.TrimSpace(s))
			return slot, []string{"slot_explicit"}, nil
		}
	}

	c := newUpstreamClient(up)
	var resp map[string]any
	_, err := c.getJSON(ctx, "ops/pg-rotation/recommendation", &resp)
	if err != nil {
		return "", nil, err
	}
	rec, _ := resp["recommendation"].(map[string]any)
	slot, _ := rec["recommended_slot"].(string)
	slot = strings.ToLower(strings.TrimSpace(slot))
	if slot == "" {
		return "", nil, errors.New("missing_recommended_slot")
	}
	warn := []string{}
	if frozen, ok := rec["frozen"].(bool); ok && frozen {
		warn = append(warn, "recommendation_frozen")
	}
	if codes, ok := rec["reason_codes"].([]any); ok && len(codes) > 0 {
		warn = append(warn, "reason_codes_present")
	}
	return slot, warn, nil
}

func executeForce(ctx context.Context, actor authz.Actor, c *upstreamClient, plan Plan) (any, error) {
	slotRaw, _ := plan.Params["slot"].(string)
	slot := strings.ToLower(strings.TrimSpace(slotRaw))
	if slot == "" {
		return nil, errors.New("missing_slot")
	}

	duration := intParam(plan.Params, "duration_minutes", 30, 1, 180)
	reason := strings.TrimSpace(stringParam(plan.Params, "reason", "auto_scribe"))

	applyNow := boolParam(plan.Params, "apply_now", false)
	restartWorkers := boolParam(plan.Params, "restart_workers", false)
	if (applyNow || restartWorkers) && actor.Role < authz.RoleAdmin {
		return nil, errors.New("admin_required")
	}

	body := map[string]any{
		"slot":             slot,
		"duration_minutes": duration,
		"reason":           reason,
		"apply_now":        applyNow,
		"restart_workers":  restartWorkers,
	}

	var resp map[string]any
	code, err := c.postJSON(ctx, "ops/pg-rotation/force", body, &resp)
	if err != nil {
		return map[string]any{
			"upstream_http_status": code,
			"target_redact":        true,
			"upstream_verified":    false,
		}, err
	}

	after := map[string]any{}
	_, _ = c.getJSON(ctx, "ops/pg-rotation/status", &after)
	afterRedacted := redactUpstreamStatus(after)
	verified := false
	if pg, ok := afterRedacted["pg"].(map[string]any); ok {
		if fa, ok := pg["pg_force_active"].(bool); ok && fa {
			if fs, ok := pg["pg_force_slot"].(string); ok && strings.ToLower(strings.TrimSpace(fs)) == slot {
				verified = true
			}
		}
	}

	return map[string]any{
		"upstream_http_status": code,
		"slot":                 slot,
		"duration_minutes":     duration,
		"apply_now":            applyNow,
		"restart_workers":      restartWorkers,
		"response_ok":          true,
		"status_after":         afterRedacted,
		"target_redact":        true,
		"upstream_verified":    verified,
	}, nil
}

func executeWorkersSync(ctx context.Context, c *upstreamClient, plan Plan) (any, error) {
	prune := boolParam(plan.Params, "prune", false)
	body := map[string]any{"prune": prune}
	var resp map[string]any
	code, err := c.postJSON(ctx, "ops/workers/sync-pg-slots", body, &resp)
	if err != nil {
		return map[string]any{"upstream_http_status": code, "target_redact": true, "upstream_verified": false}, err
	}
	verified := false
	if ok, _ := resp["ok"].(bool); ok {
		verified = true
	}
	return map[string]any{
		"upstream_http_status": code,
		"prune":                prune,
		"response":             keepKeys(resp, []string{"ok", "from_slot", "workers", "prune", "attempted", "ok_count", "results"}),
		"target_redact":        true,
		"upstream_verified":    verified,
	}, nil
}

type workerListResp struct {
	Workers []struct {
		ID      int64  `json:"id"`
		URL     string `json:"url"`
		Enabled bool   `json:"enabled"`
	} `json:"workers"`
}

func executeWorkersRestartAll(ctx context.Context, c *upstreamClient, plan Plan) (any, error) {
	var wl workerListResp
	code, err := c.getJSON(ctx, "ops/workers", &wl)
	if err != nil {
		return map[string]any{"upstream_http_status": code, "target_redact": true, "upstream_verified": false}, err
	}

	workers := make([]struct {
		ID  int64
		URL string
	}, 0, len(wl.Workers))
	for _, w := range wl.Workers {
		if !w.Enabled {
			continue
		}
		u := strings.TrimSpace(w.URL)
		if u == "" {
			continue
		}
		workers = append(workers, struct {
			ID  int64
			URL string
		}{ID: w.ID, URL: strings.TrimRight(u, "/")})
	}
	sort.Slice(workers, func(i, j int) bool { return workers[i].ID < workers[j].ID })

	limit := intParam(plan.Params, "limit", 0, 0, 5000)
	if limit > 0 && len(workers) > limit {
		workers = workers[:limit]
	}

	type one struct {
		ID       int64  `json:"id"`
		URLFP    string `json:"url_fp"`
		OK       bool   `json:"ok"`
		HTTPCode int    `json:"http_code,omitempty"`
		Error    string `json:"error,omitempty"`
	}

	concurrency := envIntClamp("AUTO_SCRIBE_WORKER_RESTART_CONCURRENCY", 5, 1, 20)
	sem := make(chan struct{}, concurrency)
	var mu sync.Mutex
	results := make([]one, 0, len(workers))
	okCount := 0

	var wg sync.WaitGroup
	wg.Add(len(workers))
	for _, w := range workers {
		w := w
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			urlFP := fpURL(w.URL)
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.URL+"/ops/restart", strings.NewReader("{}"))
			if err != nil {
				mu.Lock()
				results = append(results, one{ID: w.ID, URLFP: urlFP, OK: false, Error: "build_request_failed"})
				mu.Unlock()
				return
			}
			req.Header.Set("Authorization", "Bearer "+c.adminKey)
			req.Header.Set("Content-Type", "application/json")

			res, err := c.http.Do(req)
			if err != nil {
				mu.Lock()
				results = append(results, one{ID: w.ID, URLFP: urlFP, OK: false, Error: "request_failed"})
				mu.Unlock()
				return
			}
			_ = res.Body.Close()

			ok := res.StatusCode >= 200 && res.StatusCode < 300
			mu.Lock()
			if ok {
				okCount++
				results = append(results, one{ID: w.ID, URLFP: urlFP, OK: true, HTTPCode: res.StatusCode})
			} else {
				results = append(results, one{ID: w.ID, URLFP: urlFP, OK: false, HTTPCode: res.StatusCode, Error: "http_" + strconv.Itoa(res.StatusCode)})
			}
			mu.Unlock()
		}()
	}
	wg.Wait()

	sort.Slice(results, func(i, j int) bool { return results[i].ID < results[j].ID })

	verified := okCount == len(workers)
	return map[string]any{
		"upstream_http_status": code,
		"attempted":            len(workers),
		"ok_count":             okCount,
		"results":              results,
		"target_redact":        true,
		"upstream_verified":    verified,
	}, nil
}

func fpURL(u string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(u)))
	return hex.EncodeToString(sum[:])[:12]
}

func redactUpstreamStatus(resp map[string]any) map[string]any {
	// Keep only safe, high-level fields.
	out := map[string]any{}
	if v, ok := resp["ok"]; ok {
		out["ok"] = v
	}
	if v, ok := resp["now"]; ok {
		out["now"] = v
	}
	if v, ok := resp["connected_mismatch"]; ok {
		out["connected_mismatch"] = v
	}
	if pg, ok := resp["pg"].(map[string]any); ok {
		out["pg"] = keepKeys(pg, []string{"pg_slot", "pg_schedule_slot", "pg_force_active", "pg_force_slot", "pg_force_until", "pg_switch_count_1h"})
	}
	out["target_redact"] = true
	return out
}

func keepKeys(m map[string]any, keys []string) map[string]any {
	out := map[string]any{}
	for _, k := range keys {
		if v, ok := m[k]; ok {
			out[k] = v
		}
	}
	return out
}

func stringParam(m map[string]any, key string, fallback string) string {
	raw, ok := m[key]
	if !ok || raw == nil {
		return fallback
	}
	if s, ok := raw.(string); ok {
		ss := strings.TrimSpace(s)
		if ss == "" {
			return fallback
		}
		return ss
	}
	return fallback
}
