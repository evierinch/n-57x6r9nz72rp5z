package actions

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/authz"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/collector"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/pgstore"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/synthetic"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/publicerror"
	"github.com/jackc/pgx/v5/pgxpool"
	"log/slog"
)

const (
	ActionPGRotationForceRecommended = "pg_rotation.force_recommended"
	ActionPGRotationNeonPoolRotate   = "pg_rotation.neon_pool_rotate"
	ActionWorkersSyncPGSlots         = "workers.sync_pg_slots"
	ActionWorkersRestartAll          = "workers.restart_all"
)

type Intent string

const (
	IntentManual Intent = "manual"
	IntentAuto   Intent = "auto"
)

type Executor struct {
	logger *slog.Logger
	store  actionStore

	mu         sync.RWMutex
	override   *Mode
	overrideAt time.Time

	lastAutoAt map[string]time.Time
}

type actionStore interface {
	CreateActionRun(ctx context.Context, actorRole *string, actorFP *string, actionType string, planJSON []byte) (int64, error)
	GetActionRun(ctx context.Context, id int64) (*pgstore.ActionRun, error)
	UpdateActionRun(ctx context.Context, id int64, upd pgstore.ActionRunUpdate) error
	Pool() *pgxpool.Pool
}

func NewExecutor(logger *slog.Logger, store actionStore) *Executor {
	if logger == nil {
		logger = slog.Default()
	}
	return &Executor{
		logger:     logger,
		store:      store,
		lastAutoAt: map[string]time.Time{},
	}
}

type ModeStatus struct {
	Effective  Mode    `json:"effective"`
	Source     string  `json:"source"`
	Env        Mode    `json:"env"`
	Override   *Mode   `json:"override,omitempty"`
	OverrideAt *string `json:"override_at,omitempty"`
}

func (e *Executor) ModeStatus() ModeStatus {
	env := ModeFromEnv()
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.override == nil {
		return ModeStatus{Effective: env, Source: "env", Env: env}
	}
	at := e.overrideAt.UTC().Format(time.RFC3339)
	return ModeStatus{
		Effective:  *e.override,
		Source:     "override",
		Env:        env,
		Override:   e.override,
		OverrideAt: &at,
	}
}

func (e *Executor) SetOverrideMode(actor authz.Actor, mode Mode) error {
	if e == nil {
		return errors.New("missing_executor")
	}
	if actor.Role < authz.RoleOps {
		return errors.New("forbidden")
	}
	// Escalation control: enabling auto requires admin.
	if mode == ModeAuto && actor.Role < authz.RoleAdmin {
		return errors.New("auto_requires_admin")
	}
	e.mu.Lock()
	e.override = &mode
	e.overrideAt = time.Now().UTC()
	e.mu.Unlock()
	return nil
}

type Request struct {
	ActionType string         `json:"action_type"`
	Params     map[string]any `json:"params,omitempty"`
}

type Plan struct {
	ActionType string         `json:"action_type"`
	Intent     Intent         `json:"intent"`
	Mode       Mode           `json:"mode"`
	Params     map[string]any `json:"params,omitempty"`
	Warnings   []string       `json:"warnings,omitempty"`
	Reasons    []string       `json:"reasons,omitempty"`

	Verify []string `json:"verify,omitempty"`

	TargetRedact     bool `json:"target_redact"`
	CredentialRedact bool `json:"credential_redact"`
}

type DryRunResult struct {
	ModeStatus ModeStatus `json:"mode_status"`
	Executable bool       `json:"executable"`
	Plan       Plan       `json:"plan"`
}

type ExecuteResult struct {
	ActionRunID int64  `json:"action_run_id"`
	OK          bool   `json:"ok"`
	Status      string `json:"status"`

	ErrorType string `json:"error_type,omitempty"`
	ErrorFP   string `json:"error_fp,omitempty"`

	Result any `json:"result,omitempty"`
}

func (e *Executor) DryRun(ctx context.Context, actor authz.Actor, intent Intent, req Request) (DryRunResult, error) {
	if e == nil {
		return DryRunResult{}, errors.New("missing_executor")
	}
	modeStatus := e.ModeStatus()

	actionType := strings.TrimSpace(req.ActionType)
	if actionType == "" {
		return DryRunResult{ModeStatus: modeStatus}, errors.New("action_type_required")
	}
	if looksOAuthAction(actionType) {
		return DryRunResult{
			ModeStatus: modeStatus,
			Executable: false,
			Plan: Plan{
				ActionType:       actionType,
				Intent:           intent,
				Mode:             modeStatus.Effective,
				Reasons:          []string{"oauth_actions_forbidden"},
				TargetRedact:     true,
				CredentialRedact: true,
			},
		}, nil
	}
	if !isAllowedActionType(actionType) {
		return DryRunResult{ModeStatus: modeStatus}, errors.New("unsupported_action_type")
	}

	canExec, reasons := canExecute(modeStatus.Effective, intent)
	plan := Plan{
		ActionType:       actionType,
		Intent:           intent,
		Mode:             modeStatus.Effective,
		Params:           map[string]any{},
		Reasons:          append([]string{}, reasons...),
		Verify:           []string{"run_synthetic_if_configured"},
		TargetRedact:     true,
		CredentialRedact: true,
	}

	for k, v := range req.Params {
		plan.Params[k] = v
	}

	// Shared upstream config check for upstream actions.
	up := UpstreamFromEnv()
	if err := up.Valid(); err != nil {
		canExec = false
		plan.Reasons = append(plan.Reasons, "upstream_not_configured")
	}

	// Action-specific validation/expansion.
	switch actionType {
	case ActionPGRotationForceRecommended:
		slot, warn, err := planForceRecommended(ctx, up, req.Params)
		if err != nil {
			canExec = false
			plan.Reasons = append(plan.Reasons, "plan_failed")
			plan.Warnings = append(plan.Warnings, err.Error())
		} else {
			plan.Params["slot"] = slot
			plan.Warnings = append(plan.Warnings, warn...)
		}
	case ActionWorkersSyncPGSlots:
		plan.Params["prune"] = boolParam(req.Params, "prune", false)
	case ActionWorkersRestartAll:
		plan.Params["limit"] = intParam(req.Params, "limit", 0, 0, 5000)
	case ActionPGRotationNeonPoolRotate:
		expanded, warn, reason, err := planNeonPoolRotate(ctx, up, req.Params)
		if err != nil {
			canExec = false
			plan.Reasons = append(plan.Reasons, "plan_failed")
			plan.Warnings = append(plan.Warnings, err.Error())
		} else {
			for k, v := range expanded {
				plan.Params[k] = v
			}
			plan.Warnings = append(plan.Warnings, warn...)
			plan.Reasons = append(plan.Reasons, reason...)
			plan.Verify = []string{
				"baseline_migrate",
				"force_slot",
				"verify_neon_active_time_freeze",
			}
		}
	}

	return DryRunResult{
		ModeStatus: modeStatus,
		Executable: canExec,
		Plan:       plan,
	}, nil
}

func (e *Executor) PlanAction(ctx context.Context, actor authz.Actor, req Request) (int64, DryRunResult, error) {
	if e == nil || e.store == nil {
		return 0, DryRunResult{}, errors.New("store_not_configured")
	}
	dr, err := e.DryRun(ctx, actor, IntentManual, req)
	if err != nil {
		return 0, dr, err
	}
	planJSON, _ := json.Marshal(dr.Plan)
	role := actor.Role.String()
	fp := actor.TokenFP
	id, err := e.store.CreateActionRun(ctx, &role, &fp, dr.Plan.ActionType, planJSON)
	if err != nil {
		return 0, dr, err
	}
	return id, dr, nil
}

func (e *Executor) ExecuteActionRun(ctx context.Context, actor authz.Actor, id int64) (ExecuteResult, error) {
	return e.executeActionRun(ctx, actor, id, IntentManual)
}

func (e *Executor) AutoPlanAndExecute(ctx context.Context, req Request) (*ExecuteResult, error) {
	if e == nil || e.store == nil {
		return nil, errors.New("store_not_configured")
	}
	modeStatus := e.ModeStatus()
	if modeStatus.Effective != ModeAuto {
		return &ExecuteResult{
			OK:        false,
			Status:    "skipped",
			ErrorType: "mode_not_auto",
			Result: map[string]any{
				"mode":   modeStatus.Effective,
				"source": modeStatus.Source,
			},
		}, nil
	}

	cooldownSec := envIntClamp("AUTO_SCRIBE_AUTO_ACTION_COOLDOWN_SECONDS", 1800, 60, 24*3600)
	actionType := strings.TrimSpace(req.ActionType)
	if actionType == "" {
		return nil, errors.New("action_type_required")
	}

	now := time.Now().UTC()
	e.mu.Lock()
	last := e.lastAutoAt[actionType]
	if !last.IsZero() && now.Sub(last) < time.Duration(cooldownSec)*time.Second {
		e.mu.Unlock()
		remaining := int((time.Duration(cooldownSec)*time.Second - now.Sub(last) + time.Second - 1) / time.Second)
		if remaining < 0 {
			remaining = 0
		}
		return &ExecuteResult{
			OK:        false,
			Status:    "skipped",
			ErrorType: "auto_cooldown",
			Result: map[string]any{
				"action_type":       actionType,
				"cooldown_seconds":  cooldownSec,
				"remaining_seconds": remaining,
				"last_auto_at":      last.UTC().Format(time.RFC3339),
			},
		}, nil
	}
	e.mu.Unlock()

	sys := authz.Actor{Role: authz.RoleOps}
	dr, err := e.DryRun(ctx, sys, IntentAuto, req)
	if err != nil {
		return nil, err
	}
	if !dr.Executable {
		return &ExecuteResult{
			OK:        false,
			Status:    "skipped",
			ErrorType: "plan_not_executable",
			Result: map[string]any{
				"mode_status": dr.ModeStatus,
				"plan":        dr.Plan,
			},
		}, nil
	}
	planJSON, _ := json.Marshal(dr.Plan)
	role := "system"
	id, err := e.store.CreateActionRun(ctx, &role, nil, dr.Plan.ActionType, planJSON)
	if err != nil {
		return nil, err
	}
	out, err := e.executeActionRun(ctx, sys, id, IntentAuto)
	if err == nil && out.OK {
		e.mu.Lock()
		e.lastAutoAt[actionType] = now
		e.mu.Unlock()
	}
	return &out, err
}

func (e *Executor) executeActionRun(ctx context.Context, actor authz.Actor, id int64, intent Intent) (ExecuteResult, error) {
	if e == nil || e.store == nil {
		return ExecuteResult{}, errors.New("store_not_configured")
	}
	if actor.Role < authz.RoleOps {
		return ExecuteResult{}, errors.New("forbidden")
	}
	run, err := e.store.GetActionRun(ctx, id)
	if err != nil {
		return ExecuteResult{}, err
	}

	var plan Plan
	_ = json.Unmarshal(run.Plan, &plan)

	modeStatus := e.ModeStatus()
	canExec, reasons := canExecute(modeStatus.Effective, intent)
	if !canExec {
		ok := false
		errType := "mode_blocked"
		errMsg := strings.Join(reasons, ";")
		_ = e.store.UpdateActionRun(ctx, id, pgstore.ActionRunUpdate{
			Status:       "blocked",
			OK:           &ok,
			ErrorType:    &errType,
			ErrorMessage: &errMsg,
		})
		return ExecuteResult{ActionRunID: id, OK: false, Status: "blocked", ErrorType: errType, ErrorFP: collector.Fingerprint(errType, errMsg)}, nil
	}

	_ = e.store.UpdateActionRun(ctx, id, pgstore.ActionRunUpdate{Status: "executing"})

	resAny, execErr := e.executeOne(ctx, actor, plan)
	errType, errFP := classifyExecErr(execErr)

	upstreamVerified := true
	if m, ok := resAny.(map[string]any); ok {
		if v, ok := m["upstream_verified"].(bool); ok {
			upstreamVerified = v
		}
	}

	synthOK := true
	synthRes := map[string]any{"skipped": true}
	if execErr == nil {
		vok, vres := verifySynthetic(ctx)
		synthOK = vok
		synthRes = vres
	}

	verified := execErr == nil && upstreamVerified && synthOK
	verifyRes := map[string]any{
		"upstream":  map[string]any{"ok": upstreamVerified},
		"synthetic": synthRes,
	}

	ok := execErr == nil && verified
	status := "verified"
	if execErr != nil {
		status = "execute_failed"
	} else if !upstreamVerified || !synthOK {
		status = "verify_failed"
	}

	resultPayload, _ := json.Marshal(map[string]any{
		"exec":   resAny,
		"verify": verifyRes,
	})
	upd := pgstore.ActionRunUpdate{
		Status:     status,
		OK:         &ok,
		ResultJSON: resultPayload,
	}
	if execErr != nil {
		msg := publicerror.SanitizeMessage(execErr.Error(), 200)
		upd.ErrorType = &errType
		upd.ErrorMessage = &msg
	}
	_ = e.store.UpdateActionRun(ctx, id, upd)

	return ExecuteResult{
		ActionRunID: id,
		OK:          ok,
		Status:      status,
		ErrorType:   errType,
		ErrorFP:     errFP,
		Result:      map[string]any{"exec": resAny, "verify": verifyRes},
	}, nil
}

func (e *Executor) executeOne(ctx context.Context, actor authz.Actor, plan Plan) (any, error) {
	actionType := strings.TrimSpace(plan.ActionType)
	if looksOAuthAction(actionType) {
		return nil, errors.New("oauth_forbidden")
	}
	up := UpstreamFromEnv()
	if err := up.Valid(); err != nil {
		return nil, errors.New("upstream_not_configured")
	}
	c := newUpstreamClient(up)

	switch actionType {
	case ActionPGRotationForceRecommended:
		return executeForce(ctx, actor, c, plan)
	case ActionPGRotationNeonPoolRotate:
		return e.executeNeonPoolRotate(ctx, actor, c, plan)
	case ActionWorkersSyncPGSlots:
		return executeWorkersSync(ctx, c, plan)
	case ActionWorkersRestartAll:
		return executeWorkersRestartAll(ctx, c, plan)
	default:
		return nil, errors.New("unsupported_action_type")
	}
}

func verifySynthetic(ctx context.Context) (bool, map[string]any) {
	steps, err := synthetic.StepsFromEnv()
	if err != nil || len(steps) == 0 {
		return true, map[string]any{
			"skipped":            true,
			"validation_limited": "synthetic_not_configured",
		}
	}
	run, err := synthetic.Execute(ctx, steps, synthetic.Options{})
	ok := err == nil && run.OK
	return ok, map[string]any{
		"skipped": false,
		"ok":      ok,
		"run":     run,
	}
}

func canExecute(mode Mode, intent Intent) (bool, []string) {
	switch mode {
	case ModeDisabled:
		return false, []string{"mode_disabled"}
	case ModeManual:
		if intent == IntentAuto {
			return false, []string{"mode_manual_blocks_auto"}
		}
		return true, nil
	case ModeOAuthManualOnly:
		if intent == IntentAuto {
			return false, []string{"mode_oauth_manual_only_blocks_auto"}
		}
		return true, nil
	case ModeAuto:
		return true, nil
	default:
		return false, []string{"mode_invalid"}
	}
}

func looksOAuthAction(actionType string) bool {
	l := strings.ToLower(strings.TrimSpace(actionType))
	return strings.HasPrefix(l, "oauth.") || strings.Contains(l, "oauth")
}

func isAllowedActionType(actionType string) bool {
	switch strings.TrimSpace(actionType) {
	case ActionPGRotationForceRecommended, ActionPGRotationNeonPoolRotate, ActionWorkersSyncPGSlots, ActionWorkersRestartAll:
		return true
	default:
		return false
	}
}

func classifyExecErr(err error) (string, string) {
	if err == nil {
		return "", ""
	}
	typ := collector.ClassifyError(err)
	if typ == "unknown" {
		typ = "action_failed"
	}
	fp := collector.Fingerprint(typ, err.Error())
	return typ, fp
}

func boolParam(m map[string]any, key string, fallback bool) bool {
	raw, ok := m[key]
	if !ok || raw == nil {
		return fallback
	}
	switch v := raw.(type) {
	case bool:
		return v
	case string:
		s := strings.ToLower(strings.TrimSpace(v))
		return s == "1" || s == "true" || s == "yes" || s == "y" || s == "on"
	default:
		return fallback
	}
}

func intParam(m map[string]any, key string, fallback int, min int, max int) int {
	raw, ok := m[key]
	if !ok || raw == nil {
		return fallback
	}
	n := fallback
	switch v := raw.(type) {
	case float64:
		n = int(v)
	case int:
		n = v
	case string:
		if vv, err := strconv.Atoi(strings.TrimSpace(v)); err == nil {
			n = vv
		}
	}
	if n < min {
		n = min
	}
	if max > min && n > max {
		n = max
	}
	return n
}
