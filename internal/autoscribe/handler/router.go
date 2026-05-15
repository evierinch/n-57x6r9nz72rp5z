package handler

import (
	"encoding/json"
	"html/template"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/actions"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/authz"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/service"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/pgstore"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/config"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/instanceid"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/publicerror"
	"github.com/go-chi/chi/v5"
)

type Router struct {
	svc *service.Service
}

func NewRouter(cfg config.Config, svc *service.Service) http.Handler {
	r := chi.NewRouter()
	h := &Router{svc: svc}

	r.Use(h.auditMiddleware)

	r.Get("/", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/ui", http.StatusFound)
	})

	r.Get("/ping", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"status":      "ok",
			"now":         time.Now().UTC().Format(time.RFC3339),
			"instance_id": instanceid.Get(),
		})
	})

	r.Group(func(r chi.Router) {
		r.Use(authz.WithAuth)
		r.Use(authz.RequireRole(authz.RoleReadOnly))
		r.Get("/health", h.health)
		r.Get("/credentials/overview", h.credentialsOverview)
		r.Get("/observations", h.observations)
		r.Get("/reports/latest", h.reportsLatest)
		r.Get("/reports/history", h.reportsHistory)
		r.Get("/reports/{id}", h.reportGet)
		r.Get("/proposals/patch/{id}", h.proposalPatchGet)
		r.Get("/prs", h.prRunsList)
		r.Get("/prs/{id}", h.prRunGet)
		r.Get("/evidence/bundle/export", h.evidenceBundleExport)
		r.Get("/pg/rotation/status", h.pgRotationStatus)
		r.Get("/pg/sync/status", h.pgSyncStatus)
		r.Get("/calls/search", h.callsSearch)
		r.Get("/errors/top", h.errorsTop)
		r.Get("/actions/audit", h.audit)
		r.Get("/actions/mode", h.actionsMode)
		r.Get("/ui", h.ui)
	})

	r.Group(func(r chi.Router) {
		r.Use(authz.WithAuth)
		r.Use(authz.RequireRole(authz.RoleOps))
		r.Post("/credentials/oauth/confirm", h.credentialsOAuthConfirm)
		r.Post("/proposals/note", h.proposalNoteCreate)
		r.Post("/proposals/patch", h.proposalPatchCreate)
		r.Post("/proposals/patch/{id}/promote-pr", h.proposalPatchPromotePR)
		r.Post("/prs/{id}/sync", h.prRunSync)
		r.Post("/actions/mode", h.actionsSetMode)
		r.Post("/actions/dry-run", h.actionsDryRun)
		r.Post("/actions/plan", h.actionsPlan)
		r.Post("/actions/execute", h.actionsExecute)
	})

	return r
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func (h *Router) auditMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)

		if h.svc == nil || h.svc.Audit() == nil {
			return
		}

		act := authz.ActorFromContext(r.Context())
		action := "http." + strings.ToLower(r.Method) + ":" + r.URL.Path
		ok := rec.status < 400
		h.svc.Audit().Add(act, action, ok, strconv.Itoa(rec.status), "", map[string]any{"status": rec.status})
	})
}

func (h *Router) health(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, h.svc.Health(r.Context()))
}

func (h *Router) credentialsOverview(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.CredentialsOverview(r.Context())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "credentials_overview_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": out})
}

func (h *Router) credentialsOAuthConfirm(w http.ResponseWriter, r *http.Request) {
	act := authz.ActorFromContext(r.Context())
	if err := h.svc.CredentialsOAuthConfirm(r.Context(), act); err != nil {
		if strings.Contains(err.Error(), "forbidden") {
			writeError(w, http.StatusForbidden, "credentials_confirm_forbidden", err.Error())
			return
		}
		writeError(w, http.StatusServiceUnavailable, "credentials_confirm_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true})
}

func (h *Router) observations(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := parseInt(q.Get("limit"), 200, 1, 2000)
	offset := parseInt(q.Get("offset"), 0, 0, 200000)
	windowSec := parseInt(q.Get("window_seconds"), 3600, 60, 14*24*3600)

	until := time.Now().UTC()
	if raw := strings.TrimSpace(q.Get("until")); raw != "" {
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			until = t.UTC()
		} else {
			writeError(w, http.StatusBadRequest, "invalid_until", "until must be RFC3339")
			return
		}
	}
	since := until.Add(-time.Duration(windowSec) * time.Second)
	if raw := strings.TrimSpace(q.Get("since")); raw != "" {
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			since = t.UTC()
		} else {
			writeError(w, http.StatusBadRequest, "invalid_since", "since must be RFC3339")
			return
		}
	}

	var src *string
	if raw := strings.TrimSpace(q.Get("source")); raw != "" {
		src = &raw
	}
	var sev *string
	if raw := strings.TrimSpace(q.Get("severity")); raw != "" {
		sev = &raw
	}
	var tag *string
	if raw := strings.TrimSpace(q.Get("tag")); raw != "" {
		tag = &raw
	}

	items, err := h.svc.ListObservations(r.Context(), pgstore.ObservationListQuery{
		Since:    since,
		Until:    until,
		Limit:    limit,
		Offset:   offset,
		Source:   src,
		Severity: sev,
		Tag:      tag,
	})
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "observations_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":     true,
		"since":  since.Format(time.RFC3339),
		"until":  until.Format(time.RFC3339),
		"limit":  limit,
		"offset": offset,
		"items":  items,
	})
}

func (h *Router) reportsLatest(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.LatestReport(r.Context())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "report_latest_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "report": out})
}

func (h *Router) reportsHistory(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := parseInt(q.Get("limit"), 50, 1, 500)
	offset := parseInt(q.Get("offset"), 0, 0, 200000)
	out, err := h.svc.ListReports(r.Context(), limit, offset)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "reports_history_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "limit": limit, "offset": offset, "items": out})
}

func (h *Router) reportGet(w http.ResponseWriter, r *http.Request) {
	raw := strings.TrimSpace(chi.URLParam(r, "id"))
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "invalid_id", "id must be a positive integer")
		return
	}
	out, err := h.svc.GetReport(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "report_get_failed", err.Error())
		return
	}
	if out == nil {
		writeError(w, http.StatusNotFound, "not_found", "report not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "report": out})
}

func (h *Router) proposalNoteCreate(w http.ResponseWriter, r *http.Request) {
	act := authz.ActorFromContext(r.Context())
	var req service.ProposalNoteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_body", "Invalid JSON body")
		return
	}
	out, err := h.svc.CreateProposalNote(r.Context(), act, req)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "proposal_note_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": out})
}

func (h *Router) proposalPatchCreate(w http.ResponseWriter, r *http.Request) {
	act := authz.ActorFromContext(r.Context())
	var req service.ProposalPatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_body", "Invalid JSON body")
		return
	}
	out, err := h.svc.CreateProposalPatch(r.Context(), act, req)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "proposal_patch_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": out})
}

func (h *Router) proposalPatchGet(w http.ResponseWriter, r *http.Request) {
	act := authz.ActorFromContext(r.Context())
	raw := strings.TrimSpace(chi.URLParam(r, "id"))
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "invalid_id", "id must be a positive integer")
		return
	}
	name, content, err := h.svc.GetProposalPatchFile(r.Context(), act, id)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "proposal_patch_get_failed", err.Error())
		return
	}

	w.Header().Set("Content-Type", "text/x-diff; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if strings.TrimSpace(name) == "" {
		name = "proposal.patch"
	}
	w.Header().Set("Content-Disposition", `attachment; filename="`+publicerror.SanitizeMessage(name, 200)+`"`)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(content)
}

func (h *Router) proposalPatchPromotePR(w http.ResponseWriter, r *http.Request) {
	act := authz.ActorFromContext(r.Context())
	raw := strings.TrimSpace(chi.URLParam(r, "id"))
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "invalid_id", "id must be a positive integer")
		return
	}
	var req service.ProposalPromotePRRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_body", "Invalid JSON body")
		return
	}
	out, err := h.svc.PromoteProposalPatchToDraftPR(r.Context(), act, id, req)
	if err != nil {
		msg := strings.TrimSpace(err.Error())
		switch {
		case msg == "forbidden":
			writeError(w, http.StatusForbidden, "proposal_pr_forbidden", msg)
		case msg == "invalid_report_id" || msg == "evidence_required" || msg == "rollback_required" || msg == "patch_has_no_files" || msg == "patch_too_many_files" || strings.HasPrefix(msg, "path_not_allowed:"):
			writeError(w, http.StatusBadRequest, "proposal_pr_invalid", msg)
		case msg == "not_found":
			writeError(w, http.StatusNotFound, "not_found", "report not found")
		case msg == "pr_already_open":
			writeJSON(w, http.StatusConflict, map[string]any{"ok": false, "error": "pr_already_open", "result": out})
		default:
			writeError(w, http.StatusServiceUnavailable, "proposal_pr_failed", msg)
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": out})
}

func (h *Router) prRunsList(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := parseInt(q.Get("limit"), 50, 1, 500)
	offset := parseInt(q.Get("offset"), 0, 0, 200000)
	out, err := h.svc.ListPRRuns(r.Context(), limit, offset)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "prs_list_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "limit": limit, "offset": offset, "items": out})
}

func (h *Router) prRunGet(w http.ResponseWriter, r *http.Request) {
	raw := strings.TrimSpace(chi.URLParam(r, "id"))
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "invalid_id", "id must be a positive integer")
		return
	}
	out, err := h.svc.GetPRRun(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "pr_get_failed", err.Error())
		return
	}
	if out == nil {
		writeError(w, http.StatusNotFound, "not_found", "pr run not found")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": out})
}

func (h *Router) prRunSync(w http.ResponseWriter, r *http.Request) {
	act := authz.ActorFromContext(r.Context())
	raw := strings.TrimSpace(chi.URLParam(r, "id"))
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "invalid_id", "id must be a positive integer")
		return
	}
	out, err := h.svc.SyncPRRun(r.Context(), act, id)
	if err != nil {
		msg := strings.TrimSpace(err.Error())
		switch msg {
		case "forbidden":
			writeError(w, http.StatusForbidden, "pr_sync_forbidden", msg)
		case "pr_number_missing":
			writeError(w, http.StatusBadRequest, "pr_sync_invalid", msg)
		default:
			writeError(w, http.StatusServiceUnavailable, "pr_sync_failed", msg)
		}
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": out})
}

func (h *Router) evidenceBundleExport(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	windowSec := parseInt(q.Get("window_seconds"), 3600, 60, 14*24*3600)
	limitObs := parseInt(q.Get("limit_observations"), 500, 1, 5000)

	until := time.Now().UTC()
	if raw := strings.TrimSpace(q.Get("until")); raw != "" {
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			until = t.UTC()
		} else {
			writeError(w, http.StatusBadRequest, "invalid_until", "until must be RFC3339")
			return
		}
	}
	since := until.Add(-time.Duration(windowSec) * time.Second)
	if raw := strings.TrimSpace(q.Get("since")); raw != "" {
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			since = t.UTC()
		} else {
			writeError(w, http.StatusBadRequest, "invalid_since", "since must be RFC3339")
			return
		}
	}

	out, err := h.svc.ExportEvidenceBundle(r.Context(), since, until, limitObs)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "bundle_export_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "bundle": out})
}

func (h *Router) pgRotationStatus(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.UpstreamPGRotationStatus(r.Context())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "pg_rotation_status_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": out})
}

func (h *Router) pgSyncStatus(w http.ResponseWriter, r *http.Request) {
	out, err := h.svc.UpstreamPGRotationStatus(r.Context())
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "pg_sync_status_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": out})
}

func (h *Router) callsSearch(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := parseInt(q.Get("limit"), 200, 1, 2000)
	windowSec := parseInt(q.Get("window_seconds"), 600, 60, 7*24*3600)

	until := time.Now().UTC()
	if raw := strings.TrimSpace(q.Get("until")); raw != "" {
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			until = t.UTC()
		} else {
			writeError(w, http.StatusBadRequest, "invalid_until", "until must be RFC3339")
			return
		}
	}
	since := until.Add(-time.Duration(windowSec) * time.Second)
	if raw := strings.TrimSpace(q.Get("since")); raw != "" {
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			since = t.UTC()
		} else {
			writeError(w, http.StatusBadRequest, "invalid_since", "since must be RFC3339")
			return
		}
	}

	var objectID *string
	if raw := strings.TrimSpace(q.Get("object_id")); raw != "" {
		objectID = &raw
	}
	var errType *string
	if raw := strings.TrimSpace(q.Get("error_type")); raw != "" {
		errType = &raw
	}
	var trace *string
	if raw := strings.TrimSpace(q.Get("trace_id")); raw != "" {
		trace = &raw
	}

	items, err := h.svc.SearchCalls(r.Context(), pgstore.CallSearchQuery{
		Since:      since,
		Until:      until,
		Limit:      limit,
		ObjectID:   objectID,
		ErrorType:  errType,
		TraceOrReq: trace,
	})
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "calls_search_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":    true,
		"since": since.Format(time.RFC3339),
		"until": until.Format(time.RFC3339),
		"items": items,
	})
}

func (h *Router) errorsTop(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := parseInt(q.Get("limit"), 20, 1, 200)
	windowSec := parseInt(q.Get("window_seconds"), 600, 60, 7*24*3600)

	until := time.Now().UTC()
	if raw := strings.TrimSpace(q.Get("until")); raw != "" {
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			until = t.UTC()
		} else {
			writeError(w, http.StatusBadRequest, "invalid_until", "until must be RFC3339")
			return
		}
	}
	since := until.Add(-time.Duration(windowSec) * time.Second)

	out, err := h.svc.TopErrors(r.Context(), pgstore.TopErrorsQuery{
		Since: since,
		Until: until,
		Limit: limit,
	})
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "errors_top_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":     true,
		"result": out,
	})
}

func (h *Router) actionsMode(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":   true,
		"mode": h.svc.ActionsModeStatus(),
	})
}

func (h *Router) actionsSetMode(w http.ResponseWriter, r *http.Request) {
	act := authz.ActorFromContext(r.Context())
	var body struct {
		Mode string `json:"mode"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_body", "Invalid JSON body")
		return
	}
	st, err := h.svc.ActionsSetMode(r.Context(), act, body.Mode)
	if err != nil {
		writeError(w, http.StatusForbidden, "actions_mode_forbidden", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "mode": st})
}

func (h *Router) actionsDryRun(w http.ResponseWriter, r *http.Request) {
	act := authz.ActorFromContext(r.Context())
	var req actions.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_body", "Invalid JSON body")
		return
	}
	out, err := h.svc.ActionsDryRun(r.Context(), act, req)
	if err != nil {
		writeError(w, http.StatusBadRequest, "dry_run_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": out})
}

func (h *Router) actionsPlan(w http.ResponseWriter, r *http.Request) {
	act := authz.ActorFromContext(r.Context())
	var req actions.Request
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_body", "Invalid JSON body")
		return
	}
	id, out, err := h.svc.ActionsPlan(r.Context(), act, req)
	if err != nil {
		writeError(w, http.StatusBadRequest, "plan_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "action_run_id": id, "result": out})
}

func (h *Router) actionsExecute(w http.ResponseWriter, r *http.Request) {
	act := authz.ActorFromContext(r.Context())
	var body struct {
		ID int64 `json:"id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_body", "Invalid JSON body")
		return
	}
	if body.ID <= 0 {
		writeError(w, http.StatusBadRequest, "invalid_id", "id must be > 0")
		return
	}
	out, err := h.svc.ActionsExecute(r.Context(), act, body.ID)
	if err != nil {
		writeError(w, http.StatusServiceUnavailable, "execute_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "result": out})
}

func (h *Router) audit(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	limit := parseInt(q.Get("limit"), 200, 1, 5000)
	out := map[string]any{
		"ok":     true,
		"events": h.svc.Audit().List(limit),
	}
	writeJSON(w, http.StatusOK, out)
}

type uiKV struct {
	Key   string
	Value int
}

type uiOAuthSummary struct {
	Available bool
	Error     string

	LastCheckedAt       string
	LastManualConfirmAt string

	Configured bool
	Total      int
	Active     int
	Expired    int

	ExpiringSoon []uiKV

	ProtectionRecommended bool
	ProtectionReasons     []string

	ProtectionModeActive bool
	ProtectionImpact     []string
}

type uiMaintenanceEvent struct {
	ObservedAt string
	Severity   string
	Summary    string

	Qualified string
	Mode      string
	ReportID  int64
}

type uiActionRun struct {
	ID          int64
	RequestedAt string
	ActionType  string
	Status      string
	OK          string
	ErrorType   string
}

type uiModel struct {
	service.HealthStatus

	MaintenanceWindowSeconds int
	TopErrorsWindowSeconds   int
	TopErrorsLimit           int
	ActionRunsWindowSeconds  int
	ActionRunsLimit          int

	Maintenance      []uiMaintenanceEvent
	MaintenanceError string

	TopErrors      *pgstore.TopErrorsResult
	TopErrorsError string

	OAuth uiOAuthSummary

	PGRotation      map[string]any
	PGRotationError string

	ActionRuns      []uiActionRun
	ActionRunsError string
}

func sanitizeUIErr(err error) string {
	if err == nil {
		return ""
	}
	return publicerror.SanitizeMessage(err.Error(), 120)
}

func anyBool(v any) (bool, bool) {
	b, ok := v.(bool)
	return b, ok
}

func anyString(v any) (string, bool) {
	s, ok := v.(string)
	if ok {
		return strings.TrimSpace(s), true
	}
	return "", false
}

func anyInt(v any) (int, bool) {
	switch t := v.(type) {
	case int:
		return t, true
	case int64:
		return int(t), true
	case float64:
		return int(t), true
	default:
		return 0, false
	}
}

func anyStringSlice(v any) []string {
	switch t := v.(type) {
	case []string:
		out := make([]string, 0, len(t))
		for _, s := range t {
			if v := strings.TrimSpace(s); v != "" {
				out = append(out, v)
			}
		}
		return out
	case []any:
		out := make([]string, 0, len(t))
		for _, it := range t {
			if s, ok := anyString(it); ok && s != "" {
				out = append(out, s)
			}
		}
		return out
	default:
		return nil
	}
}

func mapStringIntToKVs(v any) []uiKV {
	m, ok := v.(map[string]any)
	if !ok || len(m) == 0 {
		return nil
	}
	out := make([]uiKV, 0, len(m))
	for k, vv := range m {
		if n, ok := anyInt(vv); ok {
			out = append(out, uiKV{Key: strings.TrimSpace(k), Value: n})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		ai, errI := strconv.Atoi(out[i].Key)
		aj, errJ := strconv.Atoi(out[j].Key)
		if errI == nil && errJ == nil {
			return ai < aj
		}
		return out[i].Key < out[j].Key
	})
	return out
}

func parseOAuthSummary(cred map[string]any) uiOAuthSummary {
	sum := uiOAuthSummary{
		Available: false,
	}
	if len(cred) == 0 {
		return sum
	}
	rawOAuth, ok := cred["oauth"].(map[string]any)
	if !ok || len(rawOAuth) == 0 {
		return sum
	}

	sum.Available = true

	switch v := rawOAuth["last_checked_at"].(type) {
	case string:
		sum.LastCheckedAt = strings.TrimSpace(v)
	case *string:
		if v != nil {
			sum.LastCheckedAt = strings.TrimSpace(*v)
		}
	}
	switch v := rawOAuth["last_manual_confirm_at"].(type) {
	case string:
		sum.LastManualConfirmAt = strings.TrimSpace(v)
	case *string:
		if v != nil {
			sum.LastManualConfirmAt = strings.TrimSpace(*v)
		}
	}

	if overview, ok := rawOAuth["overview"].(map[string]any); ok && len(overview) > 0 {
		if b, ok := anyBool(overview["configured"]); ok {
			sum.Configured = b
		}
		if n, ok := anyInt(overview["total"]); ok {
			sum.Total = n
		}
		if n, ok := anyInt(overview["active"]); ok {
			sum.Active = n
		}
		if n, ok := anyInt(overview["expired_count"]); ok {
			sum.Expired = n
		}
		sum.ExpiringSoon = mapStringIntToKVs(overview["expiring_soon"])
		if b, ok := anyBool(overview["protection_recommended"]); ok {
			sum.ProtectionRecommended = b
		}
		sum.ProtectionReasons = anyStringSlice(overview["protection_reasons"])
	}

	if pm, ok := rawOAuth["protection_mode"].(map[string]any); ok && len(pm) > 0 {
		if b, ok := anyBool(pm["active"]); ok {
			sum.ProtectionModeActive = b
		}
		sum.ProtectionImpact = anyStringSlice(pm["impact"])
	}
	return sum
}

func parseMaintenance(items []pgstore.ObservationRow) []uiMaintenanceEvent {
	if len(items) == 0 {
		return nil
	}
	out := make([]uiMaintenanceEvent, 0, len(items))
	for _, it := range items {
		ev := uiMaintenanceEvent{
			ObservedAt: it.ObservedAt.UTC().Format(time.RFC3339),
			Severity:   strings.TrimSpace(it.Severity),
			Summary:    strings.TrimSpace(it.Summary),
			Qualified:  "-",
		}
		var d struct {
			ReportID  int64  `json:"report_id"`
			Qualified *bool  `json:"qualified"`
			Mode      string `json:"mode"`
		}
		if len(it.Details) > 0 && json.Unmarshal(it.Details, &d) == nil {
			ev.ReportID = d.ReportID
			ev.Mode = strings.TrimSpace(d.Mode)
			if d.Qualified != nil {
				if *d.Qualified {
					ev.Qualified = "合格"
				} else {
					ev.Qualified = "不合格"
				}
			}
		}
		out = append(out, ev)
	}
	return out
}

func sanitizeActionRuns(items []pgstore.ActionRunRow) []uiActionRun {
	if len(items) == 0 {
		return nil
	}
	out := make([]uiActionRun, 0, len(items))
	for _, it := range items {
		ok := "-"
		if it.OK != nil {
			if *it.OK {
				ok = "ok"
			} else {
				ok = "bad"
			}
		}
		errType := ""
		if it.ErrorType != nil {
			errType = strings.TrimSpace(*it.ErrorType)
		}
		out = append(out, uiActionRun{
			ID:          it.ID,
			RequestedAt: it.RequestedAt.UTC().Format(time.RFC3339),
			ActionType:  strings.TrimSpace(it.ActionType),
			Status:      strings.TrimSpace(it.Status),
			OK:          ok,
			ErrorType:   errType,
		})
	}
	return out
}

func (h *Router) ui(w http.ResponseWriter, r *http.Request) {
	status := h.svc.Health(r.Context())
	q := r.URL.Query()

	maintWindowSec := parseInt(q.Get("maintenance_window_seconds"), 24*3600, 60, 14*24*3600)
	topWinSec := parseInt(q.Get("top_errors_window_seconds"), 600, 60, 7*24*3600)
	topLimit := parseInt(q.Get("top_errors_limit"), 10, 1, 50)
	actsWinSec := parseInt(q.Get("action_runs_window_seconds"), 3600, 60, 7*24*3600)
	actsLimit := parseInt(q.Get("action_runs_limit"), 50, 1, 200)

	model := uiModel{
		HealthStatus:             status,
		MaintenanceWindowSeconds: maintWindowSec,
		TopErrorsWindowSeconds:   topWinSec,
		TopErrorsLimit:           topLimit,
		ActionRunsWindowSeconds:  actsWinSec,
		ActionRunsLimit:          actsLimit,
		PGRotation:               map[string]any{"configured": false},
	}

	now := time.Now().UTC()
	until := now.Add(5 * time.Second)

	if h.svc != nil {
		// Maintenance timeline (from Observation source=maintenance).
		src := "maintenance"
		maint, err := h.svc.ListObservations(r.Context(), pgstore.ObservationListQuery{
			Since:  until.Add(-time.Duration(maintWindowSec) * time.Second),
			Until:  until,
			Limit:  30,
			Offset: 0,
			Source: &src,
		})
		if err != nil {
			model.MaintenanceError = sanitizeUIErr(err)
		} else {
			model.Maintenance = parseMaintenance(maint)
		}

		// Top errors + dependency alerts.
		top, err := h.svc.TopErrors(r.Context(), pgstore.TopErrorsQuery{
			Since: until.Add(-time.Duration(topWinSec) * time.Second),
			Until: until,
			Limit: topLimit,
		})
		if err != nil {
			model.TopErrorsError = sanitizeUIErr(err)
		} else {
			model.TopErrors = &top
		}

		// Credentials (OAuth) summary (redacted).
		cred, err := h.svc.CredentialsOverview(r.Context())
		if err != nil {
			model.OAuth = uiOAuthSummary{Available: false, Error: sanitizeUIErr(err)}
		} else {
			model.OAuth = parseOAuthSummary(cred)
		}

		// PG rotation (upstream status is always redacted).
		pg, err := h.svc.UpstreamPGRotationStatus(r.Context())
		if err != nil {
			model.PGRotationError = sanitizeUIErr(err)
		} else if pg != nil {
			model.PGRotation = pg
		}

		// Action runs (store-backed; do not surface error_message).
		acts, err := h.svc.ListActionRuns(r.Context(),
			until.Add(-time.Duration(actsWinSec)*time.Second),
			until,
			actsLimit,
		)
		if err != nil {
			model.ActionRunsError = sanitizeUIErr(err)
		} else {
			model.ActionRuns = sanitizeActionRuns(acts)
		}
	}

	tpl := template.Must(template.New("ui").Parse(uiHTML))
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_ = tpl.Execute(w, model)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, typ string, msg string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"ok":    false,
		"error": strings.TrimSpace(typ),
		"msg":   publicerror.SanitizeMessage(msg, 200),
	})
}

func parseInt(raw string, fallback int, min int, max int) int {
	s := strings.TrimSpace(raw)
	if s == "" {
		return fallback
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return fallback
	}
	if n < min {
		n = min
	}
	if n > max {
		n = max
	}
	return n
}

const uiHTML = `<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>自动书记</title>
  <style>
    :root { color-scheme: light dark; }
    body { font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, Roboto, Helvetica, Arial; margin: 24px; }
    h1 { font-size: 20px; margin: 0 0 12px; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(280px, 1fr)); gap: 12px; }
    .card { border: 1px solid rgba(127,127,127,.3); border-radius: 10px; padding: 12px; }
    .k { font-size: 12px; opacity: .7; }
    .v { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; }
    a { color: inherit; }
    table { width: 100%; border-collapse: collapse; margin-top: 8px; }
    th, td { text-align: left; padding: 6px 4px; border-bottom: 1px solid rgba(127,127,127,.2); font-size: 13px; }
    .ok { color: #0a7; }
    .bad { color: #c33; }
    .warn { color: #d80; }
    input { width: 100%; box-sizing: border-box; padding: 6px 8px; border-radius: 8px; border: 1px solid rgba(127,127,127,.3); background: transparent; }
    button { padding: 6px 10px; border-radius: 8px; border: 1px solid rgba(127,127,127,.3); background: transparent; cursor: pointer; }
    .row { display: grid; grid-template-columns: repeat(2, 1fr); gap: 8px; margin-top: 8px; }
    .row3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 8px; margin-top: 8px; }
  </style>
</head>
<body>
  <h1>自动书记（内部）</h1>
  <div class="grid">
    <div class="card">
      <div class="k">Now</div>
      <div class="v">{{.Now}}</div>
      <div class="k" style="margin-top:8px;">Instance</div>
      <div class="v">{{.InstanceID}}</div>
      <div class="k" style="margin-top:8px;">Build</div>
      <div class="v">{{index .Version "version"}} / {{index .Version "git_sha_short"}}</div>
    </div>
    <div class="card">
      <div class="k">Doctor</div>
      <table>
        <tr><th>Tool</th><th>Status</th><th>Version</th></tr>
        <tr>
          <td>node</td>
          <td>{{if .Doctor.Node.OK}}<span class="ok">ok</span>{{else}}<span class="bad">bad</span>{{end}}</td>
          <td class="v">{{.Doctor.Node.Version}}</td>
        </tr>
        <tr>
          <td>codex</td>
          <td>{{if .Doctor.Codex.OK}}<span class="ok">ok</span>{{else}}<span class="bad">bad</span>{{end}}</td>
          <td class="v">{{.Doctor.Codex.Version}}</td>
        </tr>
      </table>
    </div>
    <div class="card">
      <div class="k">Keys / Providers</div>
      <table>
        <tr><th>Name</th><th>Key</th><th>Last</th><th>OK</th></tr>
        {{range .Providers}}
        <tr>
          <td>{{.Name}}</td>
          <td class="v">{{if .KeySet}}{{.KeyFP}}{{else}}(unset){{end}}</td>
          <td class="v">{{if .LastProbeAt}}{{.LastProbeAt}}{{end}}</td>
          <td>{{if .LastOK}}<span class="ok">ok</span>{{else}}<span class="bad">{{.LastErrorType}}</span>{{end}}</td>
        </tr>
        {{end}}
      </table>
      <div class="k" style="margin-top:8px;">注：面板不展示任何明文密钥；仅显示指纹与探测状态。</div>
    </div>
    <div class="card">
      <div class="k">Maintenance</div>
      <table>
        <tr><th>Key</th><th>Value</th></tr>
        <tr><td>actions_mode</td><td class="v">{{index .Scheduler "actions_mode"}}</td></tr>
        <tr><td>actions_mode_source</td><td class="v">{{index .Scheduler "actions_mode_source"}}</td></tr>
        <tr><td>collectors_interval_seconds</td><td class="v">{{index .Scheduler "collectors_interval_seconds"}}</td></tr>
        <tr><td>last_collect_at</td><td class="v">{{index .Scheduler "last_collect_at"}}</td></tr>
        <tr><td>last_collect_failures</td><td class="v">{{index .Scheduler "last_collect_failures"}}</td></tr>
        <tr><td>maintenance_interval_seconds</td><td class="v">{{index .Scheduler "maintenance_interval_seconds"}}</td></tr>
        <tr><td>last_maintenance_at</td><td class="v">{{index .Scheduler "last_maintenance_at"}}</td></tr>
        <tr><td>last_maintenance_mode</td><td class="v">{{index .Scheduler "last_maintenance_mode"}}</td></tr>
        <tr><td>last_maintenance_qualified</td><td class="v">{{index .Scheduler "last_maintenance_qualified"}}</td></tr>
        <tr><td>last_maintenance_report_id</td><td class="v">{{index .Scheduler "last_maintenance_report_id"}}</td></tr>
      </table>
      <div class="k" style="margin-top:8px;">提示：维护证据见 <span class="v">/reports/latest</span>、<span class="v">/reports/{id}</span>、<span class="v">/evidence/bundle/export</span></div>
    </div>
    <div class="card">
      <div class="k">Maintenance Timeline</div>
      {{if .MaintenanceError}}<div class="bad v">{{.MaintenanceError}}</div>{{end}}
      {{if .Maintenance}}
      <table>
        <tr><th>At</th><th>Qualified</th><th>Mode</th><th>Report</th></tr>
        {{range .Maintenance}}
        <tr>
          <td class="v">{{.ObservedAt}}</td>
          <td>{{if eq .Qualified "合格"}}<span class="ok">合格</span>{{else if eq .Qualified "不合格"}}<span class="bad">不合格</span>{{else}}-{{end}}</td>
          <td class="v">{{.Mode}}</td>
          <td class="v">{{if gt .ReportID 0}}<a href="/reports/{{.ReportID}}">{{.ReportID}}</a>{{else}}-{{end}}</td>
        </tr>
        {{end}}
      </table>
      {{else}}
      <div class="k" style="margin-top:8px;">No data (yet).</div>
      {{end}}
      <div class="k" style="margin-top:8px;">window: <span class="v">{{.MaintenanceWindowSeconds}}s</span>（可用 query 覆盖：<span class="v">maintenance_window_seconds</span>）</div>
    </div>
    <div class="card">
      <div class="k">Top Errors</div>
      {{if .TopErrorsError}}<div class="bad v">{{.TopErrorsError}}</div>{{end}}
      {{if .TopErrors}}
      <div class="k">Window</div>
      <div class="v">{{.TopErrors.Since.Format "2006-01-02T15:04:05Z07:00"}} → {{.TopErrors.Until.Format "2006-01-02T15:04:05Z07:00"}}</div>
      <table>
        <tr><th>ErrorType</th><th>Count</th><th>Δ</th><th>Last</th></tr>
        {{range .TopErrors.Groups}}
        <tr>
          <td class="v">{{.ErrorType}}</td>
          <td class="v">{{.Count}}</td>
          <td class="v">{{.Delta}}</td>
          <td class="v">{{.LastSeen.Format "2006-01-02T15:04:05Z07:00"}}</td>
        </tr>
        {{end}}
      </table>
      {{if .TopErrors.DependencyAlerts}}
      <div class="k" style="margin-top:8px;">Dependency Alerts</div>
      <table>
        <tr><th>Dependency</th><th>Count</th></tr>
        {{range $k, $v := .TopErrors.DependencyAlerts}}
        <tr><td class="v">{{$k}}</td><td class="v">{{$v}}</td></tr>
        {{end}}
      </table>
      {{end}}
      {{if .TopErrors.TriageSteps}}
      <div class="k" style="margin-top:8px;">Triage</div>
      <table>
        <tr><th>Step</th></tr>
        {{range .TopErrors.TriageSteps}}
        <tr><td>{{.}}</td></tr>
        {{end}}
      </table>
      {{end}}
      {{else}}
      <div class="k" style="margin-top:8px;">No data (yet).</div>
      {{end}}
      <div class="k" style="margin-top:8px;">
        <a class="v" href="/errors/top?window_seconds={{.TopErrorsWindowSeconds}}&limit={{.TopErrorsLimit}}">/errors/top</a>
        · window=<span class="v">{{.TopErrorsWindowSeconds}}s</span> limit=<span class="v">{{.TopErrorsLimit}}</span>
      </div>
    </div>
    <div class="card">
      <div class="k">Calls Search</div>
      <form method="get" action="/calls/search">
        <div class="row3">
          <div>
            <div class="k">window_seconds</div>
            <input name="window_seconds" value="600">
          </div>
          <div>
            <div class="k">limit</div>
            <input name="limit" value="200">
          </div>
          <div>
            <div class="k">object_id</div>
            <input name="object_id" placeholder="(optional)">
          </div>
        </div>
        <div class="row3">
          <div>
            <div class="k">error_type</div>
            <input name="error_type" placeholder="(optional)">
          </div>
          <div>
            <div class="k">trace_id</div>
            <input name="trace_id" placeholder="(trace or request id)">
          </div>
          <div style="align-self:end;">
            <button type="submit">Open JSON</button>
          </div>
        </div>
      </form>
      <div class="k" style="margin-top:8px;">注：本页提供“检索入口”；结果默认以 JSON 返回。</div>
    </div>
    <div class="card">
      <div class="k">Credentials / OAuth（redacted）</div>
      {{if .OAuth.Error}}<div class="bad v">{{.OAuth.Error}}</div>{{end}}
      <table>
        <tr><th>Key</th><th>Value</th></tr>
        <tr><td>last_checked_at</td><td class="v">{{.OAuth.LastCheckedAt}}</td></tr>
        <tr><td>last_manual_confirm_at</td><td class="v">{{.OAuth.LastManualConfirmAt}}</td></tr>
        <tr><td>configured</td><td class="v">{{.OAuth.Configured}}</td></tr>
        <tr><td>total / active / expired</td><td class="v">{{.OAuth.Total}} / {{.OAuth.Active}} / {{.OAuth.Expired}}</td></tr>
        <tr><td>protection_recommended</td><td class="v">{{.OAuth.ProtectionRecommended}}</td></tr>
        <tr><td>protection_mode_active</td><td class="v">{{.OAuth.ProtectionModeActive}}</td></tr>
      </table>
      {{if .OAuth.ExpiringSoon}}
      <div class="k" style="margin-top:8px;">Expiring Soon (hours)</div>
      <table>
        <tr><th>H</th><th>Count</th></tr>
        {{range .OAuth.ExpiringSoon}}
        <tr><td class="v">{{.Key}}</td><td class="v">{{.Value}}</td></tr>
        {{end}}
      </table>
      {{end}}
      {{if .OAuth.ProtectionReasons}}
      <div class="k" style="margin-top:8px;">Reasons</div>
      <table>
        <tr><th>Reason</th></tr>
        {{range .OAuth.ProtectionReasons}}
        <tr><td class="v">{{.}}</td></tr>
        {{end}}
      </table>
      {{end}}
      {{if .OAuth.ProtectionImpact}}
      <div class="k" style="margin-top:8px;">Impact</div>
      <table>
        <tr><th>Item</th></tr>
        {{range .OAuth.ProtectionImpact}}
        <tr><td class="v">{{.}}</td></tr>
        {{end}}
      </table>
      {{end}}
      <div class="k" style="margin-top:8px;"><a class="v" href="/credentials/overview">/credentials/overview</a></div>
    </div>
    <div class="card">
      <div class="k">PG Rotation（redacted）</div>
      {{if .PGRotationError}}<div class="bad v">{{.PGRotationError}}</div>{{end}}
      <table>
        <tr><th>Key</th><th>Value</th></tr>
        <tr><td>configured</td><td class="v">{{index .PGRotation "configured"}}</td></tr>
        {{with (index .PGRotation "ok")}}
        <tr><td>ok</td><td class="v">{{.}}</td></tr>
        {{end}}
        {{with (index .PGRotation "error_type")}}
        <tr><td>error_type</td><td class="v">{{.}}</td></tr>
        {{end}}
      </table>
      {{with (index .PGRotation "status")}}
      <div class="k" style="margin-top:8px;">Status</div>
      <table>
        <tr><th>Key</th><th>Value</th></tr>
        <tr><td>ok</td><td class="v">{{index . "ok"}}</td></tr>
        <tr><td>now</td><td class="v">{{index . "now"}}</td></tr>
        <tr><td>connected_mismatch</td><td class="v">{{index . "connected_mismatch"}}</td></tr>
      </table>
      {{with (index . "pg")}}
      <div class="k" style="margin-top:8px;">PG</div>
      <table>
        <tr><th>Key</th><th>Value</th></tr>
        <tr><td>pg_slot</td><td class="v">{{index . "pg_slot"}}</td></tr>
        <tr><td>pg_schedule_slot</td><td class="v">{{index . "pg_schedule_slot"}}</td></tr>
        <tr><td>pg_force_active</td><td class="v">{{index . "pg_force_active"}}</td></tr>
        <tr><td>pg_force_slot</td><td class="v">{{index . "pg_force_slot"}}</td></tr>
        <tr><td>pg_force_until</td><td class="v">{{index . "pg_force_until"}}</td></tr>
        <tr><td>pg_switch_count_1h</td><td class="v">{{index . "pg_switch_count_1h"}}</td></tr>
      </table>
      {{end}}
      {{end}}
      <div class="k" style="margin-top:8px;"><a class="v" href="/pg/rotation/status">/pg/rotation/status</a></div>
    </div>
    <div class="card">
      <div class="k">Action Runs（store-backed, redacted）</div>
      {{if .ActionRunsError}}<div class="bad v">{{.ActionRunsError}}</div>{{end}}
      {{if .ActionRuns}}
      <table>
        <tr><th>At</th><th>ID</th><th>Type</th><th>Status</th><th>OK</th><th>ErrorType</th></tr>
        {{range .ActionRuns}}
        <tr>
          <td class="v">{{.RequestedAt}}</td>
          <td class="v">{{.ID}}</td>
          <td class="v">{{.ActionType}}</td>
          <td class="v">{{.Status}}</td>
          <td>{{if eq .OK "ok"}}<span class="ok">ok</span>{{else if eq .OK "bad"}}<span class="bad">bad</span>{{else}}-{{end}}</td>
          <td class="v">{{.ErrorType}}</td>
        </tr>
        {{end}}
      </table>
      {{else}}
      <div class="k" style="margin-top:8px;">No data (yet).</div>
      {{end}}
      <div class="k" style="margin-top:8px;">window: <span class="v">{{.ActionRunsWindowSeconds}}s</span> limit: <span class="v">{{.ActionRunsLimit}}</span></div>
      <div class="k" style="margin-top:8px;">
        <a class="v" href="/actions/audit">/actions/audit</a>
        · <a class="v" href="/evidence/bundle/export?window_seconds=3600&limit_observations=200">/evidence/bundle/export</a>
      </div>
    </div>
    <div class="card">
      <div class="k">Store / Budget</div>
      <table>
        <tr><th>Key</th><th>Value</th></tr>
        <tr><td>max_conns</td><td class="v">{{index .Store "max_conns"}}</td></tr>
        <tr><td>total_conns</td><td class="v">{{index .Store "total_conns"}}</td></tr>
        <tr><td>acquired_conns</td><td class="v">{{index .Store "acquired_conns"}}</td></tr>
        <tr><td>idle_conns</td><td class="v">{{index .Store "idle_conns"}}</td></tr>
        <tr><td>peak_total_conns</td><td class="v">{{index .Store "peak_total_conns"}}</td></tr>
        <tr><td>peak_acquired_conns</td><td class="v">{{index .Store "peak_acquired_conns"}}</td></tr>
        <tr><td>budget_threshold_acquired_conns</td><td class="v">{{index .Store "budget_threshold_acquired_conns"}}</td></tr>
        <tr><td>budget_degraded</td><td class="v">{{index .Store "budget_degraded"}}</td></tr>
        <tr><td>budget_sampling</td><td class="v">{{index .Store "budget_sampling"}}</td></tr>
      </table>
      <div class="k" style="margin-top:8px;">告警：<span class="v">source=store/budget</span></div>
    </div>
    <div class="card">
      <div class="k">Current PG Write Surface</div>
      <table>
        <tr><th>Key</th><th>Value</th></tr>
        <tr><td>write_last_kind</td><td class="v">{{index .Store "write_last_kind"}}</td></tr>
        <tr><td>write_last_at</td><td class="v">{{index .Store "write_last_at"}}</td></tr>
        <tr><td>write_observations_insert</td><td class="v">{{index .Store "write_observations_insert"}}</td></tr>
        <tr><td>write_observations_kafka_front</td><td class="v">{{index .Store "write_observations_kafka_front"}}</td></tr>
        <tr><td>write_observations_kafka_front_fallback</td><td class="v">{{index .Store "write_observations_kafka_front_fallback"}}</td></tr>
        <tr><td>write_reports_insert</td><td class="v">{{index .Store "write_reports_insert"}}</td></tr>
        <tr><td>write_check_runs_start</td><td class="v">{{index .Store "write_check_runs_start"}}</td></tr>
        <tr><td>write_check_runs_finish</td><td class="v">{{index .Store "write_check_runs_finish"}}</td></tr>
        <tr><td>write_action_runs_create</td><td class="v">{{index .Store "write_action_runs_create"}}</td></tr>
        <tr><td>write_action_runs_update</td><td class="v">{{index .Store "write_action_runs_update"}}</td></tr>
        <tr><td>write_pr_runs_create</td><td class="v">{{index .Store "write_pr_runs_create"}}</td></tr>
        <tr><td>write_pr_runs_update</td><td class="v">{{index .Store "write_pr_runs_update"}}</td></tr>
        <tr><td>write_cleanup_run</td><td class="v">{{index .Store "write_cleanup_run"}}</td></tr>
        <tr><td>write_kafka_front_candidate</td><td class="v">{{index .Store "write_kafka_front_candidate"}}</td></tr>
        <tr><td>write_mysql_candidate</td><td class="v">{{index .Store "write_mysql_candidate"}}</td></tr>
      </table>
      <div class="k" style="margin-top:8px;">注：这里只盘清当前仍直打 PG 的写面，不代表 sidecar 已接管。</div>
    </div>
    <div class="card">
      <div class="k">Queue / Valkey</div>
      <table>
        <tr><th>Key</th><th>Value</th></tr>
        <tr><td>configured</td><td class="v">{{index .Queue "configured"}}</td></tr>
        <tr><td>start_error_type</td><td class="v">{{index .Queue "start_error_type"}}</td></tr>
        <tr><td>pool_total_conns</td><td class="v">{{index .Queue "pool_total_conns"}}</td></tr>
        <tr><td>pool_idle_conns</td><td class="v">{{index .Queue "pool_idle_conns"}}</td></tr>
        <tr><td>pool_stale_conns</td><td class="v">{{index .Queue "pool_stale_conns"}}</td></tr>
        <tr><td>pool_timeouts</td><td class="v">{{index .Queue "pool_timeouts"}}</td></tr>
      </table>
      <div class="k" style="margin-top:8px;">队列堆积告警见 <span class="v">source=queue/backlog</span></div>
    </div>
    <div class="card">
      <div class="k">Planned DB / Queue Sidecars</div>
      <table>
        <tr><th>Key</th><th>Value</th></tr>
        <tr><td>primary_store</td><td class="v">{{index .Sidecars "primary_store"}}</td></tr>
        <tr><td>queue_store</td><td class="v">{{index .Sidecars "queue_store"}}</td></tr>
        <tr><td>future_mysql_configured</td><td class="v">{{index .Sidecars "future_mysql_configured"}}</td></tr>
        <tr><td>future_mysql_active</td><td class="v">{{index .Sidecars "future_mysql_active"}}</td></tr>
        <tr><td>future_mysql_fp</td><td class="v">{{index .Sidecars "future_mysql_fp"}}</td></tr>
        <tr><td>future_mysql_probe_ok</td><td class="v">{{index .Sidecars "future_mysql_probe_ok"}}</td></tr>
        <tr><td>future_mysql_probe_checked_at</td><td class="v">{{index .Sidecars "future_mysql_probe_checked_at"}}</td></tr>
        <tr><td>future_mysql_probe_error_type</td><td class="v">{{index .Sidecars "future_mysql_probe_error_type"}}</td></tr>
        <tr><td>future_mysql_shadow_writes</td><td class="v">{{index .Sidecars "future_mysql_shadow_writes"}}</td></tr>
        <tr><td>future_mysql_shadow_deduped</td><td class="v">{{index .Sidecars "future_mysql_shadow_deduped"}}</td></tr>
        <tr><td>future_mysql_shadow_failures</td><td class="v">{{index .Sidecars "future_mysql_shadow_failures"}}</td></tr>
        <tr><td>future_mysql_shadow_last_write_at</td><td class="v">{{index .Sidecars "future_mysql_shadow_last_write_at"}}</td></tr>
        <tr><td>future_mysql_shadow_last_error_type</td><td class="v">{{index .Sidecars "future_mysql_shadow_last_error_type"}}</td></tr>
        <tr><td>future_mysql_shadow_init_error_type</td><td class="v">{{index .Sidecars "future_mysql_shadow_init_error_type"}}</td></tr>
        <tr><td>future_mysql_read_fallback_enabled</td><td class="v">{{index .Sidecars "future_mysql_read_fallback_enabled"}}</td></tr>
        <tr><td>future_mysql_read_fallback_surfaces</td><td class="v">{{index .Sidecars "future_mysql_read_fallback_surfaces"}}</td></tr>
        <tr><td>future_mysql_read_mode</td><td class="v">{{index .Sidecars "future_mysql_read_mode"}}</td></tr>
        <tr><td>future_mysql_read_primary_active</td><td class="v">{{index .Sidecars "future_mysql_read_primary_active"}}</td></tr>
        <tr><td>future_mysql_backfill_enabled</td><td class="v">{{index .Sidecars "future_mysql_backfill_enabled"}}</td></tr>
        <tr><td>future_mysql_backfill_interval_seconds</td><td class="v">{{index .Sidecars "future_mysql_backfill_interval_seconds"}}</td></tr>
        <tr><td>future_mysql_backfill_window_seconds</td><td class="v">{{index .Sidecars "future_mysql_backfill_window_seconds"}}</td></tr>
        <tr><td>future_mysql_backfill_limit</td><td class="v">{{index .Sidecars "future_mysql_backfill_limit"}}</td></tr>
        <tr><td>future_mysql_backfill_runs</td><td class="v">{{index .Sidecars "future_mysql_backfill_runs"}}</td></tr>
        <tr><td>future_mysql_backfill_last_at</td><td class="v">{{index .Sidecars "future_mysql_backfill_last_at"}}</td></tr>
        <tr><td>future_mysql_backfill_observations</td><td class="v">{{index .Sidecars "future_mysql_backfill_observations"}}</td></tr>
        <tr><td>future_mysql_backfill_reports</td><td class="v">{{index .Sidecars "future_mysql_backfill_reports"}}</td></tr>
        <tr><td>future_mysql_backfill_error_type</td><td class="v">{{index .Sidecars "future_mysql_backfill_error_type"}}</td></tr>
        <tr><td>future_kafka_configured</td><td class="v">{{index .Sidecars "future_kafka_configured"}}</td></tr>
        <tr><td>future_kafka_active</td><td class="v">{{index .Sidecars "future_kafka_active"}}</td></tr>
        <tr><td>future_kafka_bootstrap_count</td><td class="v">{{index .Sidecars "future_kafka_bootstrap_count"}}</td></tr>
        <tr><td>future_kafka_fp</td><td class="v">{{index .Sidecars "future_kafka_fp"}}</td></tr>
        <tr><td>future_kafka_probe_ok</td><td class="v">{{index .Sidecars "future_kafka_probe_ok"}}</td></tr>
        <tr><td>future_kafka_probe_checked_at</td><td class="v">{{index .Sidecars "future_kafka_probe_checked_at"}}</td></tr>
        <tr><td>future_kafka_probe_error_type</td><td class="v">{{index .Sidecars "future_kafka_probe_error_type"}}</td></tr>
        <tr><td>future_kafka_probe_reachable_count</td><td class="v">{{index .Sidecars "future_kafka_probe_reachable_count"}}</td></tr>
        <tr><td>future_kafka_probe_total_count</td><td class="v">{{index .Sidecars "future_kafka_probe_total_count"}}</td></tr>
        <tr><td>future_kafka_write_mode</td><td class="v">{{index .Sidecars "future_kafka_write_mode"}}</td></tr>
        <tr><td>future_kafka_topic</td><td class="v">{{index .Sidecars "future_kafka_topic"}}</td></tr>
        <tr><td>future_kafka_writes</td><td class="v">{{index .Sidecars "future_kafka_writes"}}</td></tr>
        <tr><td>future_kafka_write_failures</td><td class="v">{{index .Sidecars "future_kafka_write_failures"}}</td></tr>
        <tr><td>future_kafka_last_write_at</td><td class="v">{{index .Sidecars "future_kafka_last_write_at"}}</td></tr>
        <tr><td>future_kafka_last_error_type</td><td class="v">{{index .Sidecars "future_kafka_last_error_type"}}</td></tr>
        <tr><td>future_kafka_init_error_type</td><td class="v">{{index .Sidecars "future_kafka_init_error_type"}}</td></tr>
        <tr><td>future_sidecars_ready</td><td class="v">{{index .Sidecars "future_sidecars_ready"}}</td></tr>
        <tr><td>future_sidecars_takeover</td><td class="v">{{index .Sidecars "future_sidecars_takeover"}}</td></tr>
        <tr><td>future_storage_role</td><td class="v">{{index .Sidecars "future_storage_role"}}</td></tr>
      </table>
      <div class="k" style="margin-top:8px;">注：这里只表示已预配/可见，不代表主存储已切换。</div>
    </div>
    <div class="card">
      <div class="k">Quick Links</div>
      <table>
        <tr><th>API</th><th>Link</th></tr>
        <tr><td>观察</td><td class="v"><a href="/observations?window_seconds=3600&limit=200">/observations</a></td></tr>
        <tr><td>报告</td><td class="v"><a href="/reports/latest">/reports/latest</a></td></tr>
        <tr><td>错误聚合</td><td class="v"><a href="/errors/top?window_seconds=600&limit=20">/errors/top</a></td></tr>
        <tr><td>调用检索</td><td class="v"><a href="/calls/search?window_seconds=600&limit=200">/calls/search</a></td></tr>
        <tr><td>凭证概览</td><td class="v"><a href="/credentials/overview">/credentials/overview</a></td></tr>
        <tr><td>PG 状态</td><td class="v"><a href="/pg/rotation/status">/pg/rotation/status</a></td></tr>
        <tr><td>动作审计</td><td class="v"><a href="/actions/audit?limit=200">/actions/audit</a></td></tr>
        <tr><td>证据包</td><td class="v"><a href="/evidence/bundle/export?window_seconds=3600&limit_observations=500">/evidence/bundle/export</a></td></tr>
      </table>
      <div class="k" style="margin-top:8px;">注：所有链接仅内部使用；返回体默认脱敏。</div>
    </div>
  </div>
</body>
</html>`
