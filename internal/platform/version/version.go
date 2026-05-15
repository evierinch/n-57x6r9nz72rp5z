package version

import (
	"runtime"
	"strings"
)

// These variables are intended to be set at build time via -ldflags "-X ...".
var (
	GitSHA    = "unknown"
	BuildTime = "unknown"
	Version   = "dev"
)

func shortSHA(sha string) string {
	s := strings.TrimSpace(sha)
	if len(s) <= 8 {
		return s
	}
	return s[:8]
}

func Info(service string) map[string]any {
	return map[string]any{
		"ok":            true,
		"service":       strings.TrimSpace(service),
		"version":       strings.TrimSpace(Version),
		"git_sha":       strings.TrimSpace(GitSHA),
		"git_sha_short": shortSHA(GitSHA),
		"build_time":    strings.TrimSpace(BuildTime),
		"go": map[string]any{
			"version":  runtime.Version(),
			"compiler": runtime.Compiler,
			"os":       runtime.GOOS,
			"arch":     runtime.GOARCH,
		},
	}
}
