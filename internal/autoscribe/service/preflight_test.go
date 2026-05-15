package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestGitHubPreflight_UpdatedCompare(t *testing.T) {
	const (
		repo   = "o/r"
		branch = "main"
		token  = "tok_readonly"
		prev   = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		head   = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	)

	mux := http.NewServeMux()
	mux.HandleFunc("/repos/"+repo+"/commits/"+branch, func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer "+token {
			t.Fatalf("missing/invalid Authorization header: %q", got)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"sha": head})
	})
	mux.HandleFunc("/repos/"+repo+"/compare/"+prev+"..."+head, func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"total_commits": 2,
			"ahead_by":      2,
			"behind_by":     0,
			"files": []map[string]any{
				{"filename": "internal/autoscribe/service/service.go", "status": "modified"},
				{"filename": "README.md", "status": "modified"},
			},
		})
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	t.Setenv("AUTO_SCRIBE_GITHUB_TOKEN", token)
	t.Setenv("AUTO_SCRIBE_GITHUB_REPO", repo)
	t.Setenv("AUTO_SCRIBE_GITHUB_BRANCH", branch)
	t.Setenv("AUTO_SCRIBE_GITHUB_API_BASE", srv.URL)
	t.Setenv("AUTO_SCRIBE_GITHUB_TIMEOUT_MS", "2000")
	t.Setenv("AUTO_SCRIBE_GITHUB_DIFF_MAX_FILES", "10")

	res := githubPreflight(context.Background(), prev)
	if !res.Configured || !res.OK {
		t.Fatalf("expected configured+ok, got configured=%v ok=%v err=%q", res.Configured, res.OK, res.ErrorType)
	}
	if res.HeadSHA != head || res.PrevHeadSHA != prev {
		t.Fatalf("unexpected sha values head=%q prev=%q", res.HeadSHA, res.PrevHeadSHA)
	}
	if !res.Updated {
		t.Fatalf("expected updated=true")
	}
	if res.Compare == nil || len(res.Compare.Files) != 2 {
		t.Fatalf("expected compare files, got %+v", res.Compare)
	}

	b, _ := json.Marshal(res)
	if strings.Contains(string(b), token) {
		t.Fatalf("token leaked into preflight result")
	}
}

func TestUpstreamVersionPreflight_AndDriftMatch(t *testing.T) {
	const head = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ops/version" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"ok":            true,
			"service":       "control",
			"version":       "dev",
			"git_sha":       head,
			"git_sha_short": head[:8],
			"build_time":    "unknown",
		})
	}))
	t.Cleanup(srv.Close)

	t.Setenv("AUTO_SCRIBE_UPSTREAM_OPS_BASE_URL", srv.URL)
	t.Setenv("AUTO_SCRIBE_UPSTREAM_TIMEOUT_MS", "2000")

	up := upstreamVersionPreflight(context.Background())
	if !up.Configured || !up.OK || up.GitSHAShort != head[:8] {
		t.Fatalf("unexpected upstream result: %+v", up)
	}

	gh := GitHubPreflightResult{Configured: true, OK: true, HeadSHA: head, HeadSHAShort: head[:8]}
	drift := computeDrift(gh, up)
	if drift.Unknown || !drift.Match {
		t.Fatalf("expected drift match, got %+v", drift)
	}
}

func TestEvaluateOpsContract_BlocksOnlyOnP0(t *testing.T) {
	p := PreflightResult{
		GitHub:          GitHubPreflightResult{Configured: true, OK: true, HeadSHAShort: "aaaaaaaa"},
		UpstreamVersion: UpstreamVersionResult{Configured: true, OK: true, GitSHAShort: "aaaaaaaa"},
	}
	p.Drift = computeDrift(p.GitHub, p.UpstreamVersion)
	oc := evaluateOpsContract(p)
	if !oc.Qualified {
		t.Fatalf("expected qualified=true when only P1 gaps remain: %+v", oc)
	}

	p.Drift.Unknown = true
	p.Drift.UnknownReason = "upstream_version_unavailable"
	oc2 := evaluateOpsContract(p)
	if oc2.Qualified {
		t.Fatalf("expected qualified=false when P0 gaps exist: %+v", oc2)
	}
}
