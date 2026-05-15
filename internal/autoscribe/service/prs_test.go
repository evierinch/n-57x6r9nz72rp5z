package service

import (
	"strings"
	"testing"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/pgstore"
)

func TestCollectPatchPaths(t *testing.T) {
	patch := `diff --git a/docs/a.md b/docs/a.md
--- a/docs/a.md
+++ b/docs/a.md
@@ -1 +1 @@
-x
+y
diff --git a/internal/seedvault/x.go b/internal/seedvault/x.go
--- a/internal/seedvault/x.go
+++ b/internal/seedvault/x.go
@@ -1 +1 @@
-x
+y`
	got := collectPatchPaths(patch)
	if len(got) != 2 || got[0] != "docs/a.md" || got[1] != "internal/seedvault/x.go" {
		t.Fatalf("paths=%v", got)
	}
}

func TestPatchPathAllowed(t *testing.T) {
	if !patchPathAllowed("docs/runbook/x.md") {
		t.Fatal("expected docs path allowed")
	}
	if !patchPathAllowed("internal/control/service/adminapi/ui_x.go") {
		t.Fatal("expected ui path allowed")
	}
	if patchPathAllowed("internal/seedvault/service/service.go") {
		t.Fatal("expected seedvault path denied")
	}
	if patchPathAllowed("migrations/123.sql") {
		t.Fatal("expected migrations path denied")
	}
}

func TestBuildPRBody(t *testing.T) {
	rep := &pgstore.ReportRow{ID: 42}
	body := buildPRBody(rep, proposalPayload{PatchFP: "abc123", PatchRelPath: "patches/x.patch"}, ProposalPromotePRRequest{EvidenceMarkdown: "- e1", RollbackMarkdown: "- rollback"}, []string{"docs/a.md"})
	if strings.TrimSpace(body) == "" {
		t.Fatal("expected non-empty body")
	}
	if !strings.Contains(body, "report_id: `42`") {
		t.Fatalf("unexpected body: %s", body)
	}
}
