package service

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/collector"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/pgstore"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/publicerror"
)

func workspaceRootFromEnv() (root string, configured bool) {
	root = strings.TrimSpace(os.Getenv("AUTO_SCRIBE_WORKSPACE_ROOT"))
	configured = root != ""
	if root == "" {
		root = "/tmp/ccg-auto-scribe-workspace"
	}
	return filepath.Clean(root), configured
}

func workspaceRootSafe(root string) (bool, string) {
	r := filepath.Clean(strings.TrimSpace(root))
	if r == "" {
		return false, "root_empty"
	}
	if r == "/" || r == "." {
		return false, "root_invalid"
	}
	if !filepath.IsAbs(r) {
		return false, "root_not_absolute"
	}

	// Allow common tmp paths by prefix (root must NOT be the tmp directory itself).
	if strings.HasPrefix(r, "/tmp/") || strings.HasPrefix(r, "/var/tmp/") || strings.HasPrefix(r, "/run/") {
		return true, ""
	}

	// Allow non-tmp roots only when they are explicitly "autoscribe"-scoped, to reduce
	// the blast radius of a misconfigured cleanup root.
	lower := strings.ToLower(r)
	if strings.Contains(lower, "auto-scribe") || strings.Contains(lower, "autoscribe") {
		return true, ""
	}

	if envBool("AUTO_SCRIBE_WORKSPACE_ROOT_ALLOW_UNSAFE", false) {
		return true, "root_allow_unsafe"
	}
	return false, "root_unsafe"
}

func (s *Service) workspaceCleanupLoop(ctx context.Context) {
	if s == nil {
		return
	}
	if !envBool("AUTO_SCRIBE_WORKSPACE_CLEANUP_ENABLED", true) {
		return
	}

	interval := envIntClamp("AUTO_SCRIBE_WORKSPACE_CLEANUP_INTERVAL_SECONDS", 3600, 60, 24*3600)

	// Prime once.
	s.workspaceCleanupTick(ctx)

	t := time.NewTicker(time.Duration(interval) * time.Second)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.workspaceCleanupTick(ctx)
		}
	}
}

func (s *Service) workspaceCleanupTick(ctx context.Context) {
	if s == nil {
		return
	}

	root, rootConfigured := workspaceRootFromEnv()
	rootOK, rootReason := workspaceRootSafe(root)

	autoInit := envBool("AUTO_SCRIBE_WORKSPACE_AUTO_INIT", true)
	if autoInit && rootOK {
		_ = os.MkdirAll(root, 0o755)
	}

	now := time.Now().UTC()

	usedPct, inodeUsedPct, statErr := fsUsedPct(root)
	degradeUsed := envIntClamp("AUTO_SCRIBE_WORKSPACE_WATERLINE_USED_PCT_DEGRADE", 95, 1, 100)
	degradeInode := envIntClamp("AUTO_SCRIBE_WORKSPACE_WATERLINE_INODE_USED_PCT_DEGRADE", 95, 1, 100)
	degraded := statErr == nil && (usedPct >= degradeUsed || inodeUsedPct >= degradeInode)

	s.mu.Lock()
	if degraded != s.workspaceDegraded {
		s.workspaceDegraded = degraded
		s.workspaceDegradedUpdatedAt = now
	}
	s.mu.Unlock()

	maxDelete := envIntClamp("AUTO_SCRIBE_WORKSPACE_CLEANUP_MAX_DELETE", 200, 0, 2_000_000)
	perDirMax := maxDelete
	if perDirMax <= 0 {
		perDirMax = 0
	}

	type dirStatus struct {
		Name      string `json:"name"`
		TTLHours  int    `json:"ttl_hours"`
		Scanned   int    `json:"scanned"`
		Deleted   int    `json:"deleted"`
		ErrorType string `json:"error_type,omitempty"`
		ErrorFP   string `json:"error_fp,omitempty"`
	}

	dirs := []struct {
		name string
		ttlH int
	}{
		{"git", envIntClamp("AUTO_SCRIBE_WORKSPACE_GIT_TTL_HOURS", 7*24, 0, 365*24)},
		{"llm", envIntClamp("AUTO_SCRIBE_WORKSPACE_LLM_TTL_HOURS", 3*24, 0, 365*24)},
		{"logs", envIntClamp("AUTO_SCRIBE_WORKSPACE_LOG_TTL_HOURS", 7*24, 0, 365*24)},
		{"patches", envIntClamp("AUTO_SCRIBE_WORKSPACE_PATCH_TTL_HOURS", 7*24, 0, 365*24)},
	}

	totalDeleted := 0
	lastErrType := ""
	if !rootOK {
		lastErrType = rootReason
	}
	statuses := make([]dirStatus, 0, len(dirs))

	for _, d := range dirs {
		if d.ttlH <= 0 {
			statuses = append(statuses, dirStatus{Name: d.name, TTLHours: d.ttlH})
			continue
		}
		if !rootOK {
			statuses = append(statuses, dirStatus{Name: d.name, TTLHours: d.ttlH, ErrorType: rootReason})
			continue
		}
		dir := filepath.Join(root, d.name)
		if autoInit {
			_ = os.MkdirAll(dir, 0o755)
		}

		cutoff := now.Add(-time.Duration(d.ttlH) * time.Hour)
		deleted, scanned, err := cleanupOldEntries(dir, cutoff, perDirMax)
		totalDeleted += deleted

		st := dirStatus{Name: d.name, TTLHours: d.ttlH, Scanned: scanned, Deleted: deleted}
		if err != nil {
			st.ErrorType = collector.ClassifyError(err)
			st.ErrorFP = collector.Fingerprint(st.ErrorType, publicerror.SanitizeMessage(err.Error(), 200))
			if lastErrType == "" {
				lastErrType = st.ErrorType
			}
		}
		statuses = append(statuses, st)
	}

	if lastErrType == "" && statErr != nil {
		lastErrType = "statfs_" + collector.ClassifyError(statErr)
	}

	s.mu.Lock()
	s.workspaceCleanupLastAt = now
	s.workspaceCleanupLastDeleted = totalDeleted
	s.workspaceCleanupLastErrorType = lastErrType
	s.mu.Unlock()

	if s.store == nil {
		return
	}

	sev := "info"
	sum := "workspace cleanup"
	tags := []string{"workspace"}
	if degraded || lastErrType != "" {
		sev = "warning"
		tags = append(tags, "alert")
	}
	details, _ := json.Marshal(map[string]any{
		"now":                         now.Format(time.RFC3339),
		"root_configured":             rootConfigured,
		"root_redact":                 true,
		"root_safe":                   rootOK,
		"root_safe_reason":            strings.TrimSpace(rootReason),
		"auto_init":                   autoInit,
		"degraded":                    degraded,
		"disk_used_pct":               usedPct,
		"inode_used_pct":              inodeUsedPct,
		"degrade_used_pct":            degradeUsed,
		"degrade_inode_used_pct":      degradeInode,
		"dirs":                        statuses,
		"deleted_total":               totalDeleted,
		"error_type":                  strings.TrimSpace(lastErrType),
		"stat_error_type":             collector.ClassifyError(statErr),
		"stat_error_fp":               errFP(statErr),
		"target_redact":               true,
		"message_redact":              true,
		"workspace_cleanup_effective": true,
	})
	_ = s.store.InsertObservation(ctx, pgstore.Observation{
		ObservedAt: now,
		Severity:   sev,
		Source:     "workspace/cleanup",
		Summary:    sum,
		Details:    details,
		Tags:       tags,
	})
}

func cleanupOldEntries(dir string, cutoff time.Time, maxDelete int) (deleted int, scanned int, err error) {
	if strings.TrimSpace(dir) == "" {
		return 0, 0, errors.New("dir_empty")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, 0, nil
		}
		return 0, 0, err
	}
	for _, ent := range entries {
		scanned++
		if maxDelete > 0 && deleted >= maxDelete {
			break
		}
		name := strings.TrimSpace(ent.Name())
		if name == "" {
			continue
		}
		p := filepath.Join(dir, name)
		info, statErr := os.Lstat(p)
		if statErr != nil {
			continue
		}
		if info.ModTime().After(cutoff) {
			continue
		}
		if info.IsDir() {
			if rmErr := os.RemoveAll(p); rmErr == nil {
				deleted++
			}
			continue
		}
		if rmErr := os.Remove(p); rmErr == nil {
			deleted++
		}
	}
	return deleted, scanned, nil
}

func errFP(err error) string {
	if err == nil {
		return ""
	}
	typ := collector.ClassifyError(err)
	return collector.Fingerprint(typ, publicerror.SanitizeMessage(err.Error(), 200))
}
