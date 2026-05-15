package actions

import (
	"context"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/authz"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/pgstore"
	"github.com/jackc/pgx/v5/pgxpool"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func actionsJSONResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

type fakeActionStore struct{}

func (f *fakeActionStore) CreateActionRun(context.Context, *string, *string, string, []byte) (int64, error) {
	return 1, nil
}

func (f *fakeActionStore) GetActionRun(context.Context, int64) (*pgstore.ActionRun, error) {
	return &pgstore.ActionRun{}, nil
}

func (f *fakeActionStore) UpdateActionRun(context.Context, int64, pgstore.ActionRunUpdate) error {
	return nil
}

func (f *fakeActionStore) Pool() *pgxpool.Pool { return nil }

func TestDryRun_OAuthForbidden(t *testing.T) {
	e := NewExecutor(nil, nil)
	out, err := e.DryRun(context.Background(), authz.Actor{Role: authz.RoleAdmin}, IntentManual, Request{
		ActionType: "oauth.refresh",
	})
	if err != nil {
		t.Fatalf("expected nil err, got %v", err)
	}
	if out.Executable {
		t.Fatalf("expected not executable")
	}
	if len(out.Plan.Reasons) == 0 || out.Plan.Reasons[0] != "oauth_actions_forbidden" {
		t.Fatalf("expected oauth forbidden reason, got %+v", out.Plan.Reasons)
	}
}

func TestPlanForceRecommended_FromUpstream(t *testing.T) {
	var hits atomic.Int32
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "upstream.test" {
			return actionsJSONResponse(http.StatusNotFound, `{"error":"unknown host"}`), nil
		}
		switch r.URL.Path {
		case "/ops/pg-rotation/recommendation":
			hits.Add(1)
			return actionsJSONResponse(http.StatusOK, `{"ok":true,"recommendation":{"recommended_slot":"pg2","frozen":false,"reason_codes":[]}}`), nil
		default:
			return actionsJSONResponse(http.StatusNotFound, `{"error":"unexpected path"}`), nil
		}
	})

	slot, warn, err := planForceRecommended(context.Background(), UpstreamConfig{
		BaseURL:    "https://upstream.test",
		AdminKey:   "k",
		Timeout:    2 * time.Second,
		HTTPClient: &http.Client{Transport: transport},
	}, map[string]any{})
	if err != nil {
		t.Fatalf("planForceRecommended: %v", err)
	}
	if slot != "pg2" {
		t.Fatalf("expected pg2, got %q", slot)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 upstream hit, got %d", hits.Load())
	}
	_ = warn
}

func TestExecuteForce_AdminRequiredForApplyNow(t *testing.T) {
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "upstream.test" {
			return actionsJSONResponse(http.StatusNotFound, `{"error":"unknown host"}`), nil
		}
		switch r.URL.Path {
		case "/ops/pg-rotation/force":
			return actionsJSONResponse(http.StatusOK, `{"ok":true}`), nil
		case "/ops/pg-rotation/status":
			return actionsJSONResponse(http.StatusOK, `{"ok":true,"pg":{"pg_force_active":true,"pg_force_slot":"pg2"}}`), nil
		default:
			return actionsJSONResponse(http.StatusNotFound, `{"error":"unexpected path"}`), nil
		}
	})

	client := newUpstreamClient(UpstreamConfig{
		BaseURL:    "https://upstream.test",
		AdminKey:   "k",
		Timeout:    2 * time.Second,
		HTTPClient: &http.Client{Transport: transport},
	})

	plan := Plan{ActionType: ActionPGRotationForceRecommended, Params: map[string]any{"slot": "pg2", "apply_now": true}}
	_, err := executeForce(context.Background(), authz.Actor{Role: authz.RoleOps}, client, plan)
	if err == nil {
		t.Fatalf("expected admin_required error")
	}
}

func TestExecuteWorkersRestartAll(t *testing.T) {
	var w1, w2 atomic.Int32
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Host {
		case "upstream.test":
			if r.URL.Path == "/ops/workers" {
				return actionsJSONResponse(http.StatusOK, `{"workers":[{"id":1,"url":"https://worker-1.test","enabled":true},{"id":2,"url":"https://worker-2.test","enabled":true}]}`), nil
			}
		case "worker-1.test":
			if r.URL.Path == "/ops/restart" {
				w1.Add(1)
				return actionsJSONResponse(http.StatusOK, `{"ok":true}`), nil
			}
		case "worker-2.test":
			if r.URL.Path == "/ops/restart" {
				w2.Add(1)
				return actionsJSONResponse(http.StatusOK, `{"ok":true}`), nil
			}
		}
		return actionsJSONResponse(http.StatusNotFound, `{"error":"unexpected request"}`), nil
	})

	client := newUpstreamClient(UpstreamConfig{
		BaseURL:    "https://upstream.test",
		AdminKey:   "k",
		Timeout:    2 * time.Second,
		HTTPClient: &http.Client{Transport: transport},
	})
	out, err := executeWorkersRestartAll(context.Background(), client, Plan{ActionType: ActionWorkersRestartAll, Params: map[string]any{}})
	if err != nil {
		t.Fatalf("executeWorkersRestartAll: %v", err)
	}
	m, _ := out.(map[string]any)
	if m == nil {
		t.Fatalf("expected map result")
	}
	if w1.Load() != 1 || w2.Load() != 1 {
		t.Fatalf("expected restart calls, got w1=%d w2=%d", w1.Load(), w2.Load())
	}
}

func TestAutoPlanAndExecute_ReturnsSkippedWhenModeNotAuto(t *testing.T) {
	t.Setenv("AUTO_SCRIBE_ACTIONS_MODE", "manual")
	e := NewExecutor(nil, &fakeActionStore{})

	out, err := e.AutoPlanAndExecute(context.Background(), Request{ActionType: ActionWorkersSyncPGSlots})
	if err != nil {
		t.Fatalf("AutoPlanAndExecute: %v", err)
	}
	if out == nil {
		t.Fatal("expected skipped result, got nil")
	}
	if out.Status != "skipped" || out.ErrorType != "mode_not_auto" {
		t.Fatalf("unexpected skipped result: %+v", out)
	}
}

func TestAutoPlanAndExecute_ReturnsSkippedOnCooldown(t *testing.T) {
	t.Setenv("AUTO_SCRIBE_ACTIONS_MODE", "auto")
	t.Setenv("AUTO_SCRIBE_AUTO_ACTION_COOLDOWN_SECONDS", "600")
	e := NewExecutor(nil, &fakeActionStore{})
	e.lastAutoAt[ActionWorkersSyncPGSlots] = time.Now().UTC()

	out, err := e.AutoPlanAndExecute(context.Background(), Request{ActionType: ActionWorkersSyncPGSlots})
	if err != nil {
		t.Fatalf("AutoPlanAndExecute: %v", err)
	}
	if out == nil {
		t.Fatal("expected cooldown skip result, got nil")
	}
	if out.Status != "skipped" || out.ErrorType != "auto_cooldown" {
		t.Fatalf("unexpected cooldown result: %+v", out)
	}
}

func TestAutoPlanAndExecute_ReturnsSkippedWhenPlanNotExecutable(t *testing.T) {
	t.Setenv("AUTO_SCRIBE_ACTIONS_MODE", "auto")
	e := NewExecutor(nil, &fakeActionStore{})

	out, err := e.AutoPlanAndExecute(context.Background(), Request{ActionType: ActionWorkersSyncPGSlots})
	if err != nil {
		t.Fatalf("AutoPlanAndExecute: %v", err)
	}
	if out == nil {
		t.Fatal("expected plan_not_executable result, got nil")
	}
	if out.Status != "skipped" || out.ErrorType != "plan_not_executable" {
		t.Fatalf("unexpected plan skip result: %+v", out)
	}
}
