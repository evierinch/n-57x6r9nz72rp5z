package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/authz"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/githubpr"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/pgstore"
)

type PRMode string

const (
	PRModeOff   PRMode = "off"
	PRModeDraft PRMode = "draft"
)

type ProposalPromotePRRequest struct {
	Title                    string   `json:"title,omitempty"`
	SummaryMarkdown          string   `json:"summary_markdown,omitempty"`
	EvidenceMarkdown         string   `json:"evidence_markdown,omitempty"`
	ExpectedBehaviorMarkdown string   `json:"expected_behavior_markdown,omitempty"`
	FailureModesMarkdown     string   `json:"failure_modes_markdown,omitempty"`
	RollbackMarkdown         string   `json:"rollback_markdown,omitempty"`
	ValidationMarkdown       string   `json:"validation_markdown,omitempty"`
	BaseBranch               string   `json:"base_branch,omitempty"`
	Fingerprint              string   `json:"fingerprint,omitempty"`
	Labels                   []string `json:"labels,omitempty"`
}

type ProposalPromotePRResult struct {
	PRRunID    int64   `json:"pr_run_id"`
	PRNumber   *int    `json:"pr_number,omitempty"`
	PRURL      *string `json:"pr_url,omitempty"`
	HeadBranch *string `json:"head_branch,omitempty"`
	Status     string  `json:"status"`
	DedupKey   string  `json:"dedup_key"`
}

type prRunPayload struct {
	Kind         string   `json:"kind"`
	ReportID     int64    `json:"report_id"`
	PatchFP      string   `json:"patch_fp"`
	PatchRelPath string   `json:"patch_rel_path"`
	Fingerprint  string   `json:"fingerprint,omitempty"`
	Files        []string `json:"files,omitempty"`
	Warnings     []string `json:"warnings,omitempty"`
	Summary      string   `json:"summary,omitempty"`
	Evidence     string   `json:"evidence,omitempty"`
	Expected     string   `json:"expected,omitempty"`
	FailureModes string   `json:"failure_modes,omitempty"`
	Rollback     string   `json:"rollback,omitempty"`
	Validation   string   `json:"validation,omitempty"`
	Labels       []string `json:"labels,omitempty"`
	Provider     string   `json:"provider,omitempty"`
	Repo         string   `json:"repo,omitempty"`
	BaseBranch   string   `json:"base_branch,omitempty"`
	HeadBranch   string   `json:"head_branch,omitempty"`
	PRNumber     *int     `json:"pr_number,omitempty"`
	PRURL        *string  `json:"pr_url,omitempty"`
	CommitSHA    string   `json:"commit_sha,omitempty"`
	OpenedAt     string   `json:"opened_at,omitempty"`
	LastSyncAt   string   `json:"last_sync_at,omitempty"`
}

func (s *Service) prMode() PRMode {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv("AUTO_SCRIBE_PR_MODE")))
	switch raw {
	case "draft", "on", "enabled", "true", "1":
		return PRModeDraft
	default:
		return PRModeOff
	}
}

func (s *Service) prBroker() *githubpr.Broker {
	return githubpr.NewFromEnv(s.logger)
}

func (s *Service) PromoteProposalPatchToDraftPR(ctx context.Context, actor authz.Actor, reportID int64, req ProposalPromotePRRequest) (ProposalPromotePRResult, error) {
	if s == nil || s.store == nil {
		return ProposalPromotePRResult{}, errors.New("store_not_configured")
	}
	if actor.Role < authz.RoleOps {
		return ProposalPromotePRResult{}, errors.New("forbidden")
	}
	if s.prMode() != PRModeDraft {
		return ProposalPromotePRResult{}, errors.New("pr_mode_disabled")
	}
	broker := s.prBroker()
	if broker == nil || !broker.Configured() {
		return ProposalPromotePRResult{}, errors.New("github_pr_not_configured")
	}
	if reportID <= 0 {
		return ProposalPromotePRResult{}, errors.New("invalid_report_id")
	}

	rep, err := s.store.GetReport(ctx, reportID)
	if err != nil {
		return ProposalPromotePRResult{}, err
	}
	if rep == nil {
		return ProposalPromotePRResult{}, errors.New("not_found")
	}
	var p proposalPayload
	if len(rep.Payload) == 0 || json.Unmarshal(rep.Payload, &p) != nil {
		return ProposalPromotePRResult{}, errors.New("invalid_payload")
	}
	if strings.TrimSpace(p.Kind) != "patch" || strings.TrimSpace(p.PatchRelPath) == "" || strings.TrimSpace(p.PatchFP) == "" {
		return ProposalPromotePRResult{}, errors.New("not_a_patch_proposal")
	}
	_, patchBytes, err := s.GetProposalPatchFile(ctx, actor, reportID)
	if err != nil {
		return ProposalPromotePRResult{}, err
	}
	files := collectPatchPaths(string(patchBytes))
	if len(files) == 0 {
		return ProposalPromotePRResult{}, errors.New("patch_has_no_files")
	}
	if err := validatePatchPaths(files); err != nil {
		return ProposalPromotePRResult{}, err
	}
	if err := validateEvidenceFields(req); err != nil {
		return ProposalPromotePRResult{}, err
	}

	baseBranch := strings.TrimSpace(req.BaseBranch)
	if baseBranch == "" {
		baseBranch = broker.DefaultBaseBranch()
	}
	fingerprint := strings.TrimSpace(req.Fingerprint)
	if fingerprint == "" {
		fingerprint = strings.TrimSpace(p.PatchFP)
	}
	dedupKey := strings.TrimSpace(broker.Repo()) + "|" + baseBranch + "|" + fingerprint
	if existing, err := s.store.FindOpenPRRunByDedupKey(ctx, dedupKey); err == nil && existing != nil {
		return ProposalPromotePRResult{
			PRRunID:    existing.ID,
			PRNumber:   existing.PRNumber,
			PRURL:      existing.PRURL,
			HeadBranch: existing.HeadBranch,
			Status:     existing.Status,
			DedupKey:   existing.DedupKey,
		}, errors.New("pr_already_open")
	}

	title := strings.TrimSpace(req.Title)
	if title == "" {
		title = derivePRTitle(rep.Title, p.Title)
	}
	branch := buildPRBranchName(inferPRCategory(files), title, p.PatchFP)
	body := buildPRBody(rep, p, req, files)
	payload := prRunPayload{
		Kind:         "draft_pr",
		ReportID:     reportID,
		PatchFP:      strings.TrimSpace(p.PatchFP),
		PatchRelPath: strings.TrimSpace(p.PatchRelPath),
		Fingerprint:  fingerprint,
		Files:        files,
		Warnings:     append([]string{}, p.Warnings...),
		Summary:      strings.TrimSpace(req.SummaryMarkdown),
		Evidence:     strings.TrimSpace(req.EvidenceMarkdown),
		Expected:     strings.TrimSpace(req.ExpectedBehaviorMarkdown),
		FailureModes: strings.TrimSpace(req.FailureModesMarkdown),
		Rollback:     strings.TrimSpace(req.RollbackMarkdown),
		Validation:   strings.TrimSpace(req.ValidationMarkdown),
		Labels:       append([]string{}, req.Labels...),
		Provider:     broker.Provider(),
		Repo:         broker.Repo(),
		BaseBranch:   baseBranch,
		HeadBranch:   branch,
	}
	payloadJSON, _ := json.Marshal(payload)
	runID, err := s.store.CreatePRRun(ctx, pgstore.CreatePRRunParams{
		ReportID:    reportID,
		PatchFP:     strings.TrimSpace(p.PatchFP),
		Fingerprint: ptrStringOrNil(fingerprint),
		Provider:    broker.Provider(),
		Repo:        broker.Repo(),
		BaseBranch:  baseBranch,
		DedupKey:    dedupKey,
		PayloadJSON: payloadJSON,
	})
	if err != nil {
		if existing, lookupErr := s.store.FindOpenPRRunByDedupKey(ctx, dedupKey); lookupErr == nil && existing != nil {
			return ProposalPromotePRResult{PRRunID: existing.ID, PRNumber: existing.PRNumber, PRURL: existing.PRURL, HeadBranch: existing.HeadBranch, Status: existing.Status, DedupKey: existing.DedupKey}, errors.New("pr_already_open")
		}
		return ProposalPromotePRResult{}, err
	}

	pr, createErr := broker.CreateDraftPR(ctx, githubpr.CreateDraftPRInput{
		Title:      title,
		Body:       body,
		BranchName: branch,
		Patch:      patchBytes,
		WorkRoot:   workspaceRootValue(),
		BaseBranch: baseBranch,
	})
	now := time.Now().UTC()
	if createErr != nil {
		msg := truncatePRText(createErr.Error(), 500)
		errType := classifyPRError(createErr)
		_ = s.store.UpdatePRRunResult(ctx, pgstore.UpdatePRRunResultParams{
			ID:           runID,
			Status:       "failed",
			HeadBranch:   &branch,
			PayloadJSON:  payloadJSON,
			LastSyncAt:   &now,
			ErrorType:    &errType,
			ErrorMessage: &msg,
		})
		_ = s.store.InsertObservation(ctx, pgstore.Observation{ObservedAt: now, Severity: "warning", Source: "proposal/pr", Summary: "draft pr create failed", Details: mustJSON(map[string]any{"report_id": reportID, "pr_run_id": runID, "patch_fp": p.PatchFP, "error_type": errType, "dedup_key": dedupKey}), Tags: []string{"proposal", "pr", "alert"}})
		return ProposalPromotePRResult{PRRunID: runID, Status: "failed", DedupKey: dedupKey}, createErr
	}
	payload.PRNumber = &pr.Number
	payload.PRURL = ptrStringOrNil(pr.HTMLURL)
	payload.CommitSHA = strings.TrimSpace(pr.CommitSHA)
	payload.OpenedAt = now.Format(time.RFC3339)
	payload.LastSyncAt = now.Format(time.RFC3339)
	payloadJSON, _ = json.Marshal(payload)
	_ = s.store.UpdatePRRunResult(ctx, pgstore.UpdatePRRunResultParams{
		ID:          runID,
		Status:      "draft_open",
		HeadBranch:  &branch,
		PRNumber:    &pr.Number,
		PRURL:       ptrStringOrNil(pr.HTMLURL),
		PayloadJSON: payloadJSON,
		LastSyncAt:  &now,
	})
	_ = s.store.InsertObservation(ctx, pgstore.Observation{ObservedAt: now, Severity: "info", Source: "proposal/pr", Summary: "draft pr created", Details: mustJSON(map[string]any{"report_id": reportID, "pr_run_id": runID, "patch_fp": p.PatchFP, "pr_number": pr.Number, "pr_url": pr.HTMLURL, "dedup_key": dedupKey}), Tags: []string{"proposal", "pr"}})
	return ProposalPromotePRResult{PRRunID: runID, PRNumber: &pr.Number, PRURL: ptrStringOrNil(pr.HTMLURL), HeadBranch: &branch, Status: "draft_open", DedupKey: dedupKey}, nil
}

func (s *Service) ListPRRuns(ctx context.Context, limit int, offset int) ([]pgstore.PRRunRow, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("store_not_configured")
	}
	return s.store.ListPRRuns(ctx, limit, offset)
}

func (s *Service) GetPRRun(ctx context.Context, id int64) (*pgstore.PRRunRow, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("store_not_configured")
	}
	return s.store.GetPRRun(ctx, id)
}

func (s *Service) SyncPRRun(ctx context.Context, actor authz.Actor, id int64) (*pgstore.PRRunRow, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("store_not_configured")
	}
	if actor.Role < authz.RoleOps {
		return nil, errors.New("forbidden")
	}
	row, err := s.store.GetPRRun(ctx, id)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, errors.New("not_found")
	}
	if row.PRNumber == nil || *row.PRNumber <= 0 {
		return row, errors.New("pr_number_missing")
	}
	broker := s.prBroker()
	if broker == nil || !broker.Configured() {
		return nil, errors.New("github_pr_not_configured")
	}
	pr, err := broker.GetPullRequest(ctx, *row.PRNumber)
	if err != nil {
		return nil, err
	}
	status := mapGitHubPRStatus(pr)
	now := time.Now().UTC()
	payload := map[string]any{}
	if len(row.Payload) > 0 {
		_ = json.Unmarshal(row.Payload, &payload)
	}
	payload["pr_number"] = pr.Number
	payload["pr_url"] = pr.HTMLURL
	payload["head_branch"] = pr.BranchName
	payload["last_sync_at"] = now.Format(time.RFC3339)
	payload["state"] = pr.State
	payload["draft"] = pr.Draft
	payload["merged"] = pr.Merged
	payloadJSON, _ := json.Marshal(payload)
	_ = s.store.UpdatePRRunResult(ctx, pgstore.UpdatePRRunResultParams{ID: row.ID, Status: status, HeadBranch: ptrStringOrNil(pr.BranchName), PRNumber: &pr.Number, PRURL: ptrStringOrNil(pr.HTMLURL), PayloadJSON: payloadJSON, LastSyncAt: &now})
	return s.store.GetPRRun(ctx, id)
}

func validateEvidenceFields(req ProposalPromotePRRequest) error {
	if strings.TrimSpace(req.EvidenceMarkdown) == "" {
		return errors.New("evidence_required")
	}
	if strings.TrimSpace(req.RollbackMarkdown) == "" {
		return errors.New("rollback_required")
	}
	return nil
}

func derivePRTitle(reportTitle string, proposalTitle string) string {
	t := strings.TrimSpace(proposalTitle)
	if t == "" {
		t = strings.TrimSpace(reportTitle)
	}
	t = strings.TrimPrefix(t, "proposal: patch - ")
	t = strings.TrimPrefix(t, "proposal: patch")
	t = strings.TrimSpace(t)
	if t == "" {
		t = "draft pr proposal"
	}
	return "autoscribe: " + t
}

func buildPRBranchName(category string, title string, patchFP string) string {
	ts := time.Now().UTC().Format("200601021504")
	slug := slugify(title)
	if slug == "" {
		slug = patchFP
	}
	if len(slug) > 32 {
		slug = slug[:32]
	}
	if category == "" {
		category = "proposal"
	}
	return strings.TrimSpace("autoscribe/" + category + "/" + ts + "-" + slug)
}

func inferPRCategory(files []string) string {
	for _, f := range files {
		switch {
		case strings.HasPrefix(f, "docs/"):
			return "docs"
		case strings.HasPrefix(f, "scripts/"):
			return "scripts"
		case strings.HasPrefix(f, "internal/autoscribe/"):
			return "autoscribe"
		case strings.HasPrefix(f, "internal/control/service/adminapi/ui_"):
			return "ui"
		case strings.HasSuffix(f, "_test.go"):
			return "tests"
		}
	}
	return "proposal"
}

func collectPatchPaths(patch string) []string {
	seen := map[string]struct{}{}
	out := make([]string, 0)
	for _, raw := range strings.Split(patch, "\n") {
		line := strings.TrimSpace(raw)
		if strings.HasPrefix(line, "+++ b/") {
			p := strings.TrimPrefix(line, "+++ b/")
			p = strings.TrimSpace(p)
			if p == "" || p == "/dev/null" {
				continue
			}
			if _, ok := seen[p]; ok {
				continue
			}
			seen[p] = struct{}{}
			out = append(out, filepath.ToSlash(p))
		}
	}
	sort.Strings(out)
	return out
}

func validatePatchPaths(files []string) error {
	maxFiles := envIntClamp("AUTO_SCRIBE_PR_MAX_FILES", 8, 1, 256)
	if len(files) == 0 {
		return errors.New("patch_has_no_files")
	}
	if len(files) > maxFiles {
		return errors.New("patch_too_many_files")
	}
	for _, f := range files {
		if !patchPathAllowed(f) {
			return fmt.Errorf("path_not_allowed:%s", f)
		}
	}
	return nil
}

func patchPathAllowed(path string) bool {
	p := filepath.ToSlash(strings.TrimSpace(path))
	if p == "" {
		return false
	}
	deny := csvOrDefault("AUTO_SCRIBE_PR_PATH_DENYLIST", []string{
		"internal/seedvault/",
		"internal/tokenpool/oauthrefresh/",
		"internal/tokenpool/store/pgstore/oauth_refresh_",
		"migrations/",
		"docs/env/",
		"logo/",
	})
	for _, prefix := range deny {
		if prefix != "" && strings.HasPrefix(p, prefix) {
			return false
		}
	}
	allow := csvOrDefault("AUTO_SCRIBE_PR_PATH_ALLOWLIST", []string{
		"docs/",
		"scripts/",
		"internal/autoscribe/",
		"internal/control/service/adminapi/",
	})
	for _, prefix := range allow {
		if prefix != "" && strings.HasPrefix(p, prefix) {
			return true
		}
	}
	if strings.HasSuffix(p, "_test.go") {
		return true
	}
	if strings.HasPrefix(p, "internal/control/service/adminapi/ui_") {
		return true
	}
	return false
}

func csvOrDefault(key string, defaults []string) []string {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return defaults
	}
	out := make([]string, 0)
	for _, part := range strings.Split(raw, ",") {
		p := filepath.ToSlash(strings.TrimSpace(part))
		if p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return defaults
	}
	return out
}

func buildPRBody(rep *pgstore.ReportRow, p proposalPayload, req ProposalPromotePRRequest, files []string) string {
	b := strings.Builder{}
	b.WriteString("## Summary\n")
	if s := strings.TrimSpace(req.SummaryMarkdown); s != "" {
		b.WriteString(s + "\n\n")
	} else {
		b.WriteString("- proposal report: `" + strconv.FormatInt(rep.ID, 10) + "`\n")
		b.WriteString("- patch_fp: `" + strings.TrimSpace(p.PatchFP) + "`\n\n")
	}
	b.WriteString("## Evidence\n")
	b.WriteString(strings.TrimSpace(req.EvidenceMarkdown) + "\n\n")
	b.WriteString("## Proposed Change\n")
	for _, f := range files {
		b.WriteString("- `" + f + "`\n")
	}
	b.WriteString("\n")
	if s := strings.TrimSpace(req.ExpectedBehaviorMarkdown); s != "" {
		b.WriteString("## Expected Behavior\n" + s + "\n\n")
	}
	if s := strings.TrimSpace(req.FailureModesMarkdown); s != "" {
		b.WriteString("## Failure Modes\n" + s + "\n\n")
	}
	b.WriteString("## Rollback\n")
	b.WriteString(strings.TrimSpace(req.RollbackMarkdown) + "\n\n")
	if s := strings.TrimSpace(req.ValidationMarkdown); s != "" {
		b.WriteString("## Validation\n" + s + "\n\n")
	}
	b.WriteString("## Metadata\n")
	b.WriteString("- report_id: `" + strconv.FormatInt(rep.ID, 10) + "`\n")
	b.WriteString("- patch_fp: `" + strings.TrimSpace(p.PatchFP) + "`\n")
	if strings.TrimSpace(p.PatchRelPath) != "" {
		b.WriteString("- patch_rel_path: `" + strings.TrimSpace(p.PatchRelPath) + "`\n")
	}
	return b.String()
}

func classifyPRError(err error) string {
	msg := strings.ToLower(strings.TrimSpace(err.Error()))
	switch {
	case strings.Contains(msg, "path_not_allowed"):
		return "path_not_allowed"
	case strings.Contains(msg, "patch_too_many_files"):
		return "patch_too_many_files"
	case strings.Contains(msg, "evidence_required"):
		return "evidence_required"
	case strings.Contains(msg, "rollback_required"):
		return "rollback_required"
	case strings.Contains(msg, "github_api_http_422"):
		return "github_validation_failed"
	case strings.Contains(msg, "github_api_http_401") || strings.Contains(msg, "github_api_http_403"):
		return "github_auth_failed"
	case strings.Contains(msg, "git_"):
		return "git_failed"
	default:
		return "promote_pr_failed"
	}
}

func mapGitHubPRStatus(pr githubpr.PullRequest) string {
	if pr.Merged {
		return "merged"
	}
	if strings.EqualFold(pr.State, "closed") {
		return "draft_closed"
	}
	if pr.Draft {
		return "draft_open"
	}
	return "open"
}

func ptrStringOrNil(s string) *string {
	t := strings.TrimSpace(s)
	if t == "" {
		return nil
	}
	return &t
}

func slugify(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if lower == "" {
		return ""
	}
	b := strings.Builder{}
	lastDash := false
	for _, r := range lower {
		ok := (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')
		if ok {
			b.WriteRune(r)
			lastDash = false
			continue
		}
		if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
	}
	out := strings.Trim(b.String(), "-")
	return out
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}

func workspaceRootValue() string {
	root, _ := workspaceRootFromEnv()
	return root
}

func truncatePRText(s string, max int) string {
	t := strings.TrimSpace(s)
	if max <= 0 || len(t) <= max {
		return t
	}
	return t[:max]
}
