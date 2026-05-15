package collector

import (
	"context"
	"encoding/json"
	"runtime"
	"time"
)

type ResourceCollector struct {
	path string

	diskWarnPct  int
	inodeWarnPct int
}

func NewResourceCollector() *ResourceCollector {
	path := getenv("AUTO_SCRIBE_RESOURCE_DISK_PATH")
	if path == "" {
		path = "."
	}
	return &ResourceCollector{
		path:         path,
		diskWarnPct:  envIntClamp("AUTO_SCRIBE_RESOURCE_DISK_USED_PCT_WARN", 90, 1, 100),
		inodeWarnPct: envIntClamp("AUTO_SCRIBE_RESOURCE_INODE_USED_PCT_WARN", 90, 1, 100),
	}
}

func (c *ResourceCollector) Name() string {
	return "resource"
}

func (c *ResourceCollector) Collect(ctx context.Context) ([]Observation, error) {
	path := c.path
	if path == "" {
		path = "."
	}

	stats, err := readResourceFSStats(path)
	if err != nil {
		details, _ := json.Marshal(map[string]any{
			"now":         time.Now().UTC().Format(time.RFC3339),
			"path_redact": true,
			"error_type":  ClassifyError(err),
			"error_fp":    fpIfErr(err),
		})
		return []Observation{{
			Severity: "warning",
			Source:   "collector/resource",
			Summary:  "resource stat failed",
			Details:  details,
			Tags:     []string{"alert"},
		}}, err
	}

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	sev := "info"
	sum := "resource ok"
	tags := []string{}
	if !stats.DiskSupported {
		sum = "resource partial"
	} else if stats.UsedPct >= c.diskWarnPct || stats.InodeUsedPct >= c.inodeWarnPct {
		sev = "warning"
		sum = "resource waterline high"
		tags = append(tags, "alert")
	}

	details, _ := json.Marshal(map[string]any{
		"now": time.Now().UTC().Format(time.RFC3339),
		"disk": map[string]any{
			"supported":   stats.DiskSupported,
			"total_bytes": stats.TotalBytes,
			"free_bytes":  stats.FreeBytes,
			"used_bytes":  stats.UsedBytes,
			"used_pct":    stats.UsedPct,
		},
		"inode": map[string]any{
			"supported": stats.InodeSupported,
			"total":     stats.InodesTotal,
			"free":      stats.InodesFree,
			"used":      stats.InodesUsed,
			"used_pct":  stats.InodeUsedPct,
		},
		"runtime": map[string]any{
			"goroutines":     runtime.NumGoroutine(),
			"mem_alloc":      ms.Alloc,
			"mem_sys":        ms.Sys,
			"mem_heap_inuse": ms.HeapInuse,
		},
		"path_redact": true,
	})

	return []Observation{{
		Severity: sev,
		Source:   "collector/resource",
		Summary:  sum,
		Details:  details,
		Tags:     tags,
	}}, nil
}
