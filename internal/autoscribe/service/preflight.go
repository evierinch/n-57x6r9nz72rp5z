package service

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/collector"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/pgstore"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/publicerror"
)

type GitHubChangedFile struct {
	Filename string `json:"filename"`
	Status   string `json:"status"`
}

type GitHubCompareSummary struct {
	TotalCommits int                 `json:"total_commits,omitempty"`
	AheadBy      int                 `json:"ahead_by,omitempty"`
	BehindBy     int                 `json:"behind_by,omitempty"`
	Files        []GitHubChangedFile `json:"files,omitempty"`
	Truncated    bool                `json:"truncated,omitempty"`
}

type GitHubPreflightResult struct {
	Configured bool `json:"configured"`
	OK         bool `json:"ok"`

	Repo   string `json:"repo,omitempty"`
	Branch string `json:"branch,omitempty"`

	HeadSHA      string `json:"head_sha,omitempty"`
	HeadSHAShort string `json:"head_sha_short,omitempty"`

	PrevHeadSHA      string `json:"prev_head_sha,omitempty"`
	PrevHeadSHAShort string `json:"prev_head_sha_short,omitempty"`

	Updated bool                  `json:"updated,omitempty"`
	Compare *GitHubCompareSummary `json:"compare,omitempty"`

	ErrorType string `json:"error_type,omitempty"`
	ErrorFP   string `json:"error_fp,omitempty"`

	TargetRedact bool `json:"target_redact"`
	TokenRedact  bool `json:"token_redact"`
}

type UpstreamVersionResult struct {
	Configured bool `json:"configured"`
	OK         bool `json:"ok"`

	Service     string `json:"service,omitempty"`
	Version     string `json:"version,omitempty"`
	GitSHA      string `json:"git_sha,omitempty"`
	GitSHAShort string `json:"git_sha_short,omitempty"`
	BuildTime   string `json:"build_time,omitempty"`

	ErrorType string `json:"error_type,omitempty"`
	ErrorFP   string `json:"error_fp,omitempty"`

	TargetRedact bool `json:"target_redact"`
}

type DriftResult struct {
	Unknown       bool   `json:"unknown"`
	UnknownReason string `json:"unknown_reason,omitempty"`

	Match bool `json:"match"`

	GitHubHead      string `json:"github_head,omitempty"`
	GitHubHeadShort string `json:"github_head_short,omitempty"`

	UpstreamGitSHA      string `json:"upstream_git_sha,omitempty"`
	UpstreamGitSHAShort string `json:"upstream_git_sha_short,omitempty"`

	TargetRedact bool `json:"target_redact"`
}

type OpsContractGap struct {
	ID       string `json:"id"`
	Priority string `json:"priority"`
	Summary  string `json:"summary"`
	Fix      string `json:"fix,omitempty"`
}

type OpsContractResult struct {
	Qualified bool             `json:"qualified"`
	Gaps      []OpsContractGap `json:"gaps,omitempty"`
}

type PreflightResult struct {
	RanAt      string `json:"ran_at"`
	CheckRunID int64  `json:"check_run_id,omitempty"`

	GitHub          GitHubPreflightResult `json:"github"`
	UpstreamVersion UpstreamVersionResult `json:"upstream_version"`
	Drift           DriftResult           `json:"drift"`
	OpsContract     OpsContractResult     `json:"ops_contract"`

	TargetRedact bool `json:"target_redact"`
	TokenRedact  bool `json:"token_redact"`
}

func shaShort(sha string) string {
	s := strings.TrimSpace(sha)
	if len(s) <= 8 {
		return s
	}
	return s[:8]
}

func githubHeadSHA(ctx context.Context, client *http.Client, apiBase string, repo string, branch string, token string) (string, error) {
	base := strings.TrimRight(strings.TrimSpace(apiBase), "/")
	r := strings.TrimSpace(repo)
	b := strings.TrimSpace(branch)
	if base == "" || r == "" || b == "" || strings.TrimSpace(token) == "" {
		return "", errors.New("not_configured")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/repos/"+r+"/commits/"+b, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(token))
	req.Header.Set("Accept", "application/vnd.github+json")

	res, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return "", errors.New("github_http_" + strconv.Itoa(res.StatusCode))
	}
	var out struct {
		SHA string `json:"sha"`
	}
	if err := json.NewDecoder(res.Body).Decode(&out); err != nil {
		return "", errors.New("decode_failed")
	}
	sha := strings.TrimSpace(out.SHA)
	if sha == "" {
		return "", errors.New("missing_sha")
	}
	return sha, nil
}

func githubCompare(ctx context.Context, client *http.Client, apiBase string, repo string, baseSHA string, headSHA string, token string, maxFiles int) (*GitHubCompareSummary, error) {
	base := strings.TrimRight(strings.TrimSpace(apiBase), "/")
	r := strings.TrimSpace(repo)
	b := strings.TrimSpace(baseSHA)
	h := strings.TrimSpace(headSHA)
	if base == "" || r == "" || b == "" || h == "" || strings.TrimSpace(token) == "" {
		return nil, errors.New("not_configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/repos/"+r+"/compare/"+b+"..."+h, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(token))
	req.Header.Set("Accept", "application/vnd.github+json")

	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return nil, errors.New("github_http_" + strconv.Itoa(res.StatusCode))
	}
	var raw struct {
		TotalCommits int `json:"total_commits"`
		AheadBy      int `json:"ahead_by"`
		BehindBy     int `json:"behind_by"`
		Files        []struct {
			Filename string `json:"filename"`
			Status   string `json:"status"`
		} `json:"files"`
	}
	if err := json.NewDecoder(res.Body).Decode(&raw); err != nil {
		return nil, errors.New("decode_failed")
	}

	limit := maxFiles
	if limit <= 0 {
		limit = 30
	}
	if limit > 200 {
		limit = 200
	}
	files := make([]GitHubChangedFile, 0, minInt(len(raw.Files), limit))
	truncated := false
	for i, f := range raw.Files {
		if i >= limit {
			truncated = true
			break
		}
		files = append(files, GitHubChangedFile{
			Filename: strings.TrimSpace(f.Filename),
			Status:   strings.TrimSpace(f.Status),
		})
	}
	return &GitHubCompareSummary{
		TotalCommits: raw.TotalCommits,
		AheadBy:      raw.AheadBy,
		BehindBy:     raw.BehindBy,
		Files:        files,
		Truncated:    truncated,
	}, nil
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func githubPreflight(ctx context.Context, prevHeadSHA string) GitHubPreflightResult {
	token := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_GITHUB_TOKEN"))
	repo := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_GITHUB_REPO"))
	branch := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_GITHUB_BRANCH"))
	if branch == "" {
		branch = "main"
	}
	apiBase := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_GITHUB_API_BASE"))
	if apiBase == "" {
		apiBase = "https://api.github.com"
	}
	timeoutMS := envIntClamp("AUTO_SCRIBE_GITHUB_TIMEOUT_MS", 4000, 250, 60000)
	maxFiles := envIntClamp("AUTO_SCRIBE_GITHUB_DIFF_MAX_FILES", 30, 0, 200)

	out := GitHubPreflightResult{
		Configured:   token != "" && repo != "",
		OK:           false,
		Repo:         repo,
		Branch:       branch,
		PrevHeadSHA:  strings.TrimSpace(prevHeadSHA),
		TargetRedact: true,
		TokenRedact:  true,
	}
	out.PrevHeadSHAShort = shaShort(out.PrevHeadSHA)
	if !out.Configured {
		return out
	}

	c := &http.Client{Timeout: time.Duration(timeoutMS) * time.Millisecond}
	head, err := githubHeadSHA(ctx, c, apiBase, repo, branch, token)
	if err != nil {
		out.ErrorType = classifyGitHubErr(err)
		out.ErrorFP = collector.Fingerprint(out.ErrorType, publicerror.SanitizeMessage(err.Error(), 200))
		return out
	}
	out.HeadSHA = head
	out.HeadSHAShort = shaShort(head)
	out.OK = true

	prev := strings.TrimSpace(prevHeadSHA)
	out.Updated = prev != "" && prev != head
	if prev != "" && prev != head {
		if cmp, err := githubCompare(ctx, c, apiBase, repo, prev, head, token, maxFiles); err == nil {
			out.Compare = cmp
		} else {
			out.Compare = &GitHubCompareSummary{}
		}
	}
	return out
}

func upstreamVersionPreflight(ctx context.Context) UpstreamVersionResult {
	base := strings.TrimRight(strings.TrimSpace(os.Getenv("AUTO_SCRIBE_UPSTREAM_OPS_BASE_URL")), "/")
	timeoutMS := envIntClamp("AUTO_SCRIBE_UPSTREAM_TIMEOUT_MS", 4000, 250, 60000)

	out := UpstreamVersionResult{
		Configured:   base != "",
		OK:           false,
		TargetRedact: true,
	}
	if base == "" {
		return out
	}

	c := &http.Client{Timeout: time.Duration(timeoutMS) * time.Millisecond}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/ops/version", nil)
	if err != nil {
		out.ErrorType = "build_request_failed"
		out.ErrorFP = collector.Fingerprint(out.ErrorType, publicerror.SanitizeMessage(err.Error(), 200))
		return out
	}
	req.Header.Set("Accept", "application/json")

	res, err := c.Do(req)
	if err != nil {
		out.ErrorType = "upstream_" + collector.ClassifyError(err)
		out.ErrorFP = collector.Fingerprint(out.ErrorType, publicerror.SanitizeMessage(err.Error(), 200))
		return out
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		out.ErrorType = "upstream_http_" + strconv.Itoa(res.StatusCode)
		return out
	}

	var raw map[string]any
	if err := json.NewDecoder(res.Body).Decode(&raw); err != nil {
		out.ErrorType = "decode_failed"
		out.ErrorFP = collector.Fingerprint(out.ErrorType, publicerror.SanitizeMessage(err.Error(), 200))
		return out
	}
	if v, ok := raw["service"].(string); ok {
		out.Service = strings.TrimSpace(v)
	}
	if v, ok := raw["version"].(string); ok {
		out.Version = strings.TrimSpace(v)
	}
	if v, ok := raw["git_sha"].(string); ok {
		out.GitSHA = strings.TrimSpace(v)
	}
	if v, ok := raw["git_sha_short"].(string); ok {
		out.GitSHAShort = strings.TrimSpace(v)
	}
	if out.GitSHAShort == "" {
		out.GitSHAShort = shaShort(out.GitSHA)
	}
	if v, ok := raw["build_time"].(string); ok {
		out.BuildTime = strings.TrimSpace(v)
	}
	out.OK = true
	return out
}

func classifyGitHubErr(err error) string {
	if err == nil {
		return ""
	}
	raw := strings.TrimSpace(err.Error())
	switch {
	case strings.HasPrefix(raw, "github_http_"):
		return raw
	case raw == "decode_failed" || raw == "missing_sha":
		return raw
	case raw == "not_configured":
		return "github_not_configured"
	default:
		c := collector.ClassifyError(err)
		if c == "" {
			return "github_unknown"
		}
		return "github_" + c
	}
}

func computeDrift(gh GitHubPreflightResult, up UpstreamVersionResult) DriftResult {
	out := DriftResult{
		Unknown:      true,
		Match:        false,
		TargetRedact: true,
	}
	out.GitHubHead = gh.HeadSHA
	out.GitHubHeadShort = gh.HeadSHAShort
	out.UpstreamGitSHA = up.GitSHA
	out.UpstreamGitSHAShort = up.GitSHAShort

	if !gh.Configured || !gh.OK || gh.HeadSHAShort == "" {
		out.UnknownReason = "github_unavailable"
		return out
	}
	if !up.Configured || !up.OK || up.GitSHAShort == "" {
		out.UnknownReason = "upstream_version_unavailable"
		return out
	}

	out.Unknown = false
	out.Match = gh.HeadSHAShort == up.GitSHAShort
	return out
}

func evaluateOpsContract(p PreflightResult) OpsContractResult {
	gaps := make([]OpsContractGap, 0, 8)

	if !p.GitHub.Configured {
		gaps = append(gaps, OpsContractGap{
			ID:       "github_not_configured",
			Priority: "P0",
			Summary:  "GitHub preflight 未配置",
			Fix:      "设置 AUTO_SCRIBE_GITHUB_TOKEN + AUTO_SCRIBE_GITHUB_REPO（只读 token；不得落盘）",
		})
	} else if !p.GitHub.OK {
		gaps = append(gaps, OpsContractGap{
			ID:       "github_preflight_failed",
			Priority: "P0",
			Summary:  "GitHub preflight 取证失败",
			Fix:      "检查 GitHub token 权限/网络；必要时降低调用频率或增加超时预算",
		})
	}

	if !p.UpstreamVersion.Configured {
		gaps = append(gaps, OpsContractGap{
			ID:       "upstream_version_not_configured",
			Priority: "P0",
			Summary:  "线上版本指纹取证未配置",
			Fix:      "设置 AUTO_SCRIBE_UPSTREAM_OPS_BASE_URL 并确保暴露 /ops/version（可用网关注入鉴权）",
		})
	} else if !p.UpstreamVersion.OK {
		gaps = append(gaps, OpsContractGap{
			ID:       "upstream_version_fetch_failed",
			Priority: "P0",
			Summary:  "线上版本指纹取证失败（/ops/version）",
			Fix:      "检查线上 /ops/version 可达性（HTTP 状态/超时）与访问边界",
		})
	}

	if p.Drift.Unknown {
		gaps = append(gaps, OpsContractGap{
			ID:       "drift_unknown",
			Priority: "P0",
			Summary:  "无法计算 GH vs 线上漂移（指纹缺失）",
			Fix:      "补齐 GitHub head 与线上 /ops/version 指纹取证，确保每周期可对比",
		})
	}

	// Config fingerprint drift is allowed to be Unknown at v0, but must be explicitly tracked.
	gaps = append(gaps, OpsContractGap{
		ID:       "config_fingerprint_unknown",
		Priority: "P1",
		Summary:  "线上配置指纹漂移：当前仅覆盖版本指纹",
		Fix:      "补齐配置指纹来源（如 cluster_settings 摘要/关键开关哈希/部署标签）并纳入 Preflight",
	})

	blocking := false
	for _, g := range gaps {
		if strings.EqualFold(strings.TrimSpace(g.Priority), "P0") {
			blocking = true
			break
		}
	}
	return OpsContractResult{
		Qualified: !blocking,
		Gaps:      gaps,
	}
}

func preflightMarkdown(p PreflightResult) string {
	var b strings.Builder
	b.WriteString("### GitHub\n")
	switch {
	case !p.GitHub.Configured:
		b.WriteString("- 状态: 未配置\n")
	case !p.GitHub.OK:
		b.WriteString("- 状态: 失败（" + strings.TrimSpace(p.GitHub.ErrorType) + "）\n")
	default:
		b.WriteString("- repo: " + strings.TrimSpace(p.GitHub.Repo) + " branch: " + strings.TrimSpace(p.GitHub.Branch) + "\n")
		b.WriteString("- head: " + p.GitHub.HeadSHAShort + " updated: " + strconv.FormatBool(p.GitHub.Updated) + "\n")
		if p.GitHub.Compare != nil && len(p.GitHub.Compare.Files) > 0 {
			b.WriteString("- changes:\n")
			for _, f := range p.GitHub.Compare.Files {
				if strings.TrimSpace(f.Filename) == "" {
					continue
				}
				b.WriteString("  - " + f.Status + " " + f.Filename + "\n")
			}
			if p.GitHub.Compare.Truncated {
				b.WriteString("  - ... (truncated)\n")
			}
		}
	}

	b.WriteString("\n### Upstream Version\n")
	switch {
	case !p.UpstreamVersion.Configured:
		b.WriteString("- 状态: 未配置\n")
	case !p.UpstreamVersion.OK:
		b.WriteString("- 状态: 失败（" + strings.TrimSpace(p.UpstreamVersion.ErrorType) + "）\n")
	default:
		b.WriteString("- service: " + strings.TrimSpace(p.UpstreamVersion.Service) + " version: " + strings.TrimSpace(p.UpstreamVersion.Version) + "\n")
		b.WriteString("- git: " + strings.TrimSpace(p.UpstreamVersion.GitSHAShort) + " build_time: " + strings.TrimSpace(p.UpstreamVersion.BuildTime) + "\n")
	}

	b.WriteString("\n### Drift\n")
	if p.Drift.Unknown {
		b.WriteString("- match: unknown (" + strings.TrimSpace(p.Drift.UnknownReason) + ")\n")
	} else {
		b.WriteString("- match: " + strconv.FormatBool(p.Drift.Match) + " (github=" + strings.TrimSpace(p.Drift.GitHubHeadShort) + " upstream=" + strings.TrimSpace(p.Drift.UpstreamGitSHAShort) + ")\n")
	}

	b.WriteString("\n### Ops Contract\n")
	b.WriteString("- qualified: " + strconv.FormatBool(p.OpsContract.Qualified) + "\n")
	if len(p.OpsContract.Gaps) > 0 {
		b.WriteString("- gaps:\n")
		for _, g := range p.OpsContract.Gaps {
			line := "  - [" + strings.TrimSpace(g.Priority) + "] " + strings.TrimSpace(g.Summary)
			if strings.TrimSpace(g.Fix) != "" {
				line += " · fix: " + strings.TrimSpace(g.Fix)
			}
			b.WriteString(line + "\n")
		}
	}
	return b.String()
}

func (s *Service) runPreflight(ctx context.Context, checkRunID int64) (PreflightResult, []string, bool) {
	now := time.Now().UTC()
	out := PreflightResult{
		RanAt:        now.Format(time.RFC3339),
		CheckRunID:   checkRunID,
		TargetRedact: true,
		TokenRedact:  true,
	}
	prevHead := ""
	if s != nil && s.store != nil {
		if prev, err := s.store.LatestObservationBySource(ctx, "preflight/github"); err == nil && prev != nil && len(prev.Details) > 0 {
			var parsed GitHubPreflightResult
			if json.Unmarshal(prev.Details, &parsed) == nil {
				prevHead = strings.TrimSpace(parsed.HeadSHA)
			}
		}
	}

	out.GitHub = githubPreflight(ctx, prevHead)
	out.UpstreamVersion = upstreamVersionPreflight(ctx)
	out.Drift = computeDrift(out.GitHub, out.UpstreamVersion)
	out.OpsContract = evaluateOpsContract(out)

	suggestions := []string{}
	for _, g := range out.OpsContract.Gaps {
		if strings.EqualFold(strings.TrimSpace(g.Priority), "P0") && strings.TrimSpace(g.Fix) != "" {
			suggestions = append(suggestions, g.Fix)
		}
	}

	if s != nil && s.store != nil {
		// Persist as Observations for search & correlation.
		writeObs := func(source string, sev string, sum string, details any, tags []string) {
			b, _ := json.Marshal(details)
			_ = s.store.InsertObservation(ctx, pgstore.Observation{
				ObservedAt: now,
				Severity:   sev,
				Source:     source,
				Summary:    sum,
				Details:    b,
				Tags:       tags,
			})
		}

		ghSev := "info"
		ghTags := []string{"preflight"}
		if out.GitHub.Configured && !out.GitHub.OK {
			ghSev = "warning"
			ghTags = append(ghTags, "alert")
		}
		writeObs("preflight/github", ghSev, "github preflight", out.GitHub, ghTags)

		upSev := "info"
		upTags := []string{"preflight"}
		if out.UpstreamVersion.Configured && !out.UpstreamVersion.OK {
			upSev = "warning"
			upTags = append(upTags, "alert")
		}
		writeObs("preflight/upstream_version", upSev, "upstream version preflight", out.UpstreamVersion, upTags)

		driftSev := "info"
		driftTags := []string{"preflight"}
		if !out.Drift.Unknown && !out.Drift.Match {
			driftSev = "warning"
			driftTags = append(driftTags, "alert")
		}
		if out.Drift.Unknown {
			driftSev = "warning"
			driftTags = append(driftTags, "alert")
		}
		writeObs("preflight/drift", driftSev, "preflight drift", out.Drift, driftTags)

		ocSev := "info"
		ocTags := []string{"preflight"}
		if !out.OpsContract.Qualified {
			ocSev = "warning"
			ocTags = append(ocTags, "alert")
		}
		writeObs("preflight/ops_contract", ocSev, "ops contract evaluation", out.OpsContract, ocTags)
	}

	return out, suggestions, out.OpsContract.Qualified
}
