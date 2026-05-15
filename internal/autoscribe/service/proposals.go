package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/authz"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/pgstore"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/publicerror"
)

type ProposalNoteRequest struct {
	Title        string `json:"title"`
	BodyMarkdown string `json:"body_markdown,omitempty"`
}

type ProposalPatchRequest struct {
	Title string `json:"title"`
	Patch string `json:"patch"`
}

type ProposalCreateResult struct {
	ReportID int64 `json:"report_id"`

	PatchFP    string `json:"patch_fp,omitempty"`
	PatchBytes int    `json:"patch_bytes,omitempty"`
}

type proposalPayload struct {
	Kind string `json:"kind"`

	Title string `json:"title"`

	PatchFP      string `json:"patch_fp,omitempty"`
	PatchBytes   int    `json:"patch_bytes,omitempty"`
	PatchRelPath string `json:"patch_rel_path,omitempty"`

	Warnings []string `json:"warnings,omitempty"`

	TargetRedact bool `json:"target_redact"`
}

var (
	reSecretBearer = regexp.MustCompile(`(?i)\bbearer\s+[a-z0-9._-]{16,}`)
	reSecretSK     = regexp.MustCompile(`\bsk-[a-z0-9_-]{16,}\b`)
	reURIConn      = regexp.MustCompile(`(?i)\b(?:postgres(?:ql)?|redis)://[^\s"'<>]+`)

	reDropDatabase = regexp.MustCompile(`(?i)\bdrop\s+database\b`)
	reDropTable    = regexp.MustCompile(`(?i)\bdrop\s+table\b`)
	reTruncate     = regexp.MustCompile(`(?i)\btruncate\s+table\b`)
	reDeleteFrom   = regexp.MustCompile(`(?i)\bdelete\s+from\b`)
)

func (s *Service) proposalsEnabled() bool {
	return envBool("AUTO_SCRIBE_PROPOSALS_ENABLED", false)
}

func (s *Service) CreateProposalNote(ctx context.Context, actor authz.Actor, req ProposalNoteRequest) (ProposalCreateResult, error) {
	if s == nil || s.store == nil {
		return ProposalCreateResult{}, errors.New("store_not_configured")
	}
	if !s.proposalsEnabled() {
		return ProposalCreateResult{}, errors.New("proposals_disabled")
	}
	if actor.Role < authz.RoleOps {
		return ProposalCreateResult{}, errors.New("forbidden")
	}

	title := strings.TrimSpace(req.Title)
	if title == "" {
		return ProposalCreateResult{}, errors.New("title_required")
	}

	maxBytes := envIntClamp("AUTO_SCRIBE_PROPOSAL_NOTE_MAX_BYTES", 32*1024, 256, 512*1024)
	body := strings.TrimSpace(req.BodyMarkdown)
	if len(body) > maxBytes {
		body = body[:maxBytes]
	}
	body = redactProposalText(body)

	payload := proposalPayload{
		Kind:         "note",
		Title:        title,
		TargetRedact: true,
	}
	payloadJSON, _ := json.Marshal(payload)

	reportTitle := "proposal: note"
	if title != "" {
		reportTitle += " - " + title
	}
	reportID, err := s.store.InsertReport(ctx, nil, reportTitle, &body, payloadJSON)
	if err != nil {
		return ProposalCreateResult{}, err
	}

	obsDetails, _ := json.Marshal(map[string]any{
		"kind":          payload.Kind,
		"title":         payload.Title,
		"report_id":     reportID,
		"target_redact": true,
	})
	_ = s.store.InsertObservation(ctx, pgstore.Observation{
		ObservedAt: time.Now().UTC(),
		Severity:   "info",
		Source:     "proposal/note",
		Summary:    "proposal note",
		Details:    obsDetails,
		Tags:       []string{"proposal"},
	})

	return ProposalCreateResult{ReportID: reportID}, nil
}

func (s *Service) CreateProposalPatch(ctx context.Context, actor authz.Actor, req ProposalPatchRequest) (ProposalCreateResult, error) {
	if s == nil || s.store == nil {
		return ProposalCreateResult{}, errors.New("store_not_configured")
	}
	if !s.proposalsEnabled() {
		return ProposalCreateResult{}, errors.New("proposals_disabled")
	}
	if actor.Role < authz.RoleOps {
		return ProposalCreateResult{}, errors.New("forbidden")
	}

	title := strings.TrimSpace(req.Title)
	if title == "" {
		return ProposalCreateResult{}, errors.New("title_required")
	}

	patch := strings.TrimSpace(req.Patch)
	if patch == "" {
		return ProposalCreateResult{}, errors.New("patch_required")
	}

	maxBytes := envIntClamp("AUTO_SCRIBE_PROPOSAL_PATCH_MAX_BYTES", 256*1024, 1024, 2*1024*1024)
	if len(patch) > maxBytes {
		return ProposalCreateResult{}, errors.New("patch_too_large")
	}

	if reSecretBearer.MatchString(patch) || reSecretSK.MatchString(patch) || reURIConn.MatchString(patch) {
		return ProposalCreateResult{}, errors.New("patch_contains_secrets")
	}

	danger := []string{}
	if reDropDatabase.MatchString(patch) {
		danger = append(danger, "drop_database")
	}
	if reDropTable.MatchString(patch) {
		danger = append(danger, "drop_table")
	}
	if reTruncate.MatchString(patch) {
		danger = append(danger, "truncate_table")
	}
	if reDeleteFrom.MatchString(patch) {
		danger = append(danger, "delete_from")
	}
	if len(danger) > 0 && !envBool("AUTO_SCRIBE_PROPOSAL_PATCH_ALLOW_DESTRUCTIVE_SQL", false) {
		return ProposalCreateResult{}, errors.New("patch_destructive_sql_forbidden")
	}

	root, _ := workspaceRootFromEnv()
	if ok, _ := workspaceRootSafe(root); !ok {
		return ProposalCreateResult{}, errors.New("workspace_root_unsafe")
	}
	patchDir := filepath.Join(root, "patches")
	_ = os.MkdirAll(patchDir, 0o755)

	fp := shaFP(patch)
	ts := time.Now().UTC().Format("20060102-150405")
	filename := fmt.Sprintf("proposal-%s-%s.patch", ts, fp)
	rel := filepath.Join("patches", filename)
	abs := filepath.Join(patchDir, filename)
	if err := os.WriteFile(abs, []byte(patch+"\n"), 0o600); err != nil {
		return ProposalCreateResult{}, err
	}

	warn := []string{}
	if len(danger) > 0 {
		warn = append(warn, "contains_destructive_sql_markers:"+strings.Join(danger, ","))
	}

	payload := proposalPayload{
		Kind:         "patch",
		Title:        title,
		PatchFP:      fp,
		PatchBytes:   len(patch),
		PatchRelPath: rel,
		Warnings:     warn,
		TargetRedact: true,
	}
	payloadJSON, _ := json.Marshal(payload)

	body := strings.Builder{}
	body.WriteString("# Patch Proposal\n\n")
	body.WriteString("- title: " + title + "\n")
	body.WriteString("- patch_fp: " + fp + "\n")
	body.WriteString("- patch_bytes: " + fmt.Sprintf("%d", len(patch)) + "\n")
	body.WriteString("- apply: disabled (proposal only)\n")
	if len(warn) > 0 {
		body.WriteString("\n## Warnings\n")
		for _, w := range warn {
			body.WriteString("- " + w + "\n")
		}
	}
	body.WriteString("\n> 下载 patch：GET /proposals/patch/{report_id}\n")

	reportTitle := "proposal: patch"
	if title != "" {
		reportTitle += " - " + title
	}
	bodyStr := body.String()
	reportID, err := s.store.InsertReport(ctx, nil, reportTitle, &bodyStr, payloadJSON)
	if err != nil {
		return ProposalCreateResult{}, err
	}

	obsDetails, _ := json.Marshal(map[string]any{
		"kind":          payload.Kind,
		"title":         payload.Title,
		"report_id":     reportID,
		"patch_fp":      payload.PatchFP,
		"patch_bytes":   payload.PatchBytes,
		"path_redact":   true,
		"warnings":      warn,
		"target_redact": true,
	})
	sev := "info"
	tags := []string{"proposal", "patch"}
	if len(warn) > 0 {
		sev = "warning"
		tags = append(tags, "alert")
	}
	_ = s.store.InsertObservation(ctx, pgstore.Observation{
		ObservedAt: time.Now().UTC(),
		Severity:   sev,
		Source:     "proposal/patch",
		Summary:    "proposal patch",
		Details:    obsDetails,
		Tags:       tags,
	})

	return ProposalCreateResult{ReportID: reportID, PatchFP: fp, PatchBytes: len(patch)}, nil
}

func (s *Service) GetProposalPatchFile(ctx context.Context, actor authz.Actor, reportID int64) (string, []byte, error) {
	if s == nil || s.store == nil {
		return "", nil, errors.New("store_not_configured")
	}
	if !s.proposalsEnabled() {
		return "", nil, errors.New("proposals_disabled")
	}
	if actor.Role < authz.RoleReadOnly {
		return "", nil, errors.New("forbidden")
	}
	if reportID <= 0 {
		return "", nil, errors.New("invalid_report_id")
	}

	rep, err := s.store.GetReport(ctx, reportID)
	if err != nil {
		return "", nil, err
	}
	if rep == nil {
		return "", nil, errors.New("not_found")
	}
	var p proposalPayload
	if len(rep.Payload) == 0 || json.Unmarshal(rep.Payload, &p) != nil {
		return "", nil, errors.New("invalid_payload")
	}
	if strings.TrimSpace(p.Kind) != "patch" || strings.TrimSpace(p.PatchRelPath) == "" {
		return "", nil, errors.New("not_a_patch_proposal")
	}

	root, _ := workspaceRootFromEnv()
	if ok, _ := workspaceRootSafe(root); !ok {
		return "", nil, errors.New("workspace_root_unsafe")
	}
	abs, err := safeWorkspaceJoin(root, p.PatchRelPath)
	if err != nil {
		return "", nil, err
	}
	b, err := os.ReadFile(abs)
	if err != nil {
		return "", nil, err
	}
	return filepath.Base(abs), b, nil
}

func safeWorkspaceJoin(root string, rel string) (string, error) {
	r := filepath.Clean(strings.TrimSpace(rel))
	if r == "" || r == "." || r == "/" {
		return "", errors.New("invalid_rel_path")
	}
	if strings.HasPrefix(r, ".."+string(os.PathSeparator)) || r == ".." {
		return "", errors.New("invalid_rel_path")
	}
	if filepath.IsAbs(r) {
		return "", errors.New("invalid_rel_path")
	}

	rootClean := filepath.Clean(strings.TrimSpace(root))
	abs := filepath.Clean(filepath.Join(rootClean, r))

	relToRoot, err := filepath.Rel(rootClean, abs)
	if err != nil {
		return "", errors.New("path_escape")
	}
	relToRoot = filepath.Clean(relToRoot)
	if relToRoot == ".." || strings.HasPrefix(relToRoot, ".."+string(os.PathSeparator)) {
		return "", errors.New("path_escape")
	}
	return abs, nil
}

func shaFP(text string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(text)))
	return hex.EncodeToString(sum[:])[:12]
}

func redactProposalText(text string) string {
	t := strings.TrimSpace(text)
	if t == "" {
		return ""
	}
	if publicerror.LooksLikeHTML(t) {
		return ""
	}
	// Keep markdown, but redact tokens and connection URIs defensively.
	t = reSecretBearer.ReplaceAllString(t, "Bearer <redacted>")
	t = reSecretSK.ReplaceAllString(t, "sk-<redacted>")
	t = reURIConn.ReplaceAllString(t, "(redacted)")
	return strings.TrimSpace(t)
}
