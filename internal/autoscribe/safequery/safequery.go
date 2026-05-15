package safequery

import (
	"errors"
	"regexp"
	"strings"

	"github.com/evierinch/ccg-auto-scribe/internal/platform/publicerror"
)

var (
	reAnyURLish = regexp.MustCompile(`(?i)\b(?:https?|postgres(?:ql)?|redis)://[^\s"'<>]+`)
	reAnyBearer = regexp.MustCompile(`(?i)\bbearer\s+[a-z0-9._-]{16,}`)
	reAnySK     = regexp.MustCompile(`\bsk-[a-z0-9_-]{16,}\b`)

	// Best-effort internal identifiers that should never be sent to third-party providers.
	// NOTE: \b does not work well for non-ASCII terms; keep this regex for ASCII-only hints.
	reInternalHintsASCII = regexp.MustCompile(`(?i)\b(?:ctrl|c0|c1|ops\s*panel)\b`)
)

var internalHintsAny = []string{
	"运维面板",
	"总控",
	"门面",
}

// RedactForThirdParty removes obvious secrets and URLs from a query before sending it
// to a third-party provider. This is best-effort and should be paired with ValidateThirdPartyQuery.
func RedactForThirdParty(input string) string {
	s := strings.TrimSpace(input)
	if s == "" {
		return ""
	}
	// Reuse the public sanitization baseline (strip HTML/control chars + redact URL/bearer/sk).
	s = publicerror.SanitizeMessage(s, 4096)
	s = reAnyURLish.ReplaceAllString(s, "(redacted)")
	s = reAnyBearer.ReplaceAllString(s, "Bearer <redacted>")
	s = reAnySK.ReplaceAllString(s, "sk-<redacted>")
	return strings.TrimSpace(s)
}

// ValidateThirdPartyQuery enforces a fail-closed policy: if a query still contains
// obvious secrets/URLs/internal identifiers, it must not be sent to a third-party provider.
func ValidateThirdPartyQuery(query string) error {
	q := strings.TrimSpace(query)
	if q == "" {
		return errors.New("empty query")
	}
	if reAnyURLish.MatchString(q) {
		return errors.New("query contains url/connection string")
	}
	if reAnyBearer.MatchString(q) || strings.Contains(strings.ToLower(q), "authorization:") {
		return errors.New("query contains bearer/authorization")
	}
	if reAnySK.MatchString(q) {
		return errors.New("query contains api key pattern")
	}
	if reInternalHintsASCII.MatchString(q) {
		return errors.New("query contains internal identifier hints")
	}
	for _, hint := range internalHintsAny {
		if strings.Contains(q, hint) {
			return errors.New("query contains internal identifier hints")
		}
	}
	if strings.Contains(strings.ToLower(q), "c0") {
		return errors.New("query contains internal identifier hints")
	}
	return nil
}
