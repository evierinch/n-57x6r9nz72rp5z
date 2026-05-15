package publicerror

import (
	"regexp"
	"strings"
	"unicode/utf8"
)

const DefaultServiceUnavailableMessage = "服务暂时不可用，请稍后重试"

var (
	reStripControlChars = regexp.MustCompile(`[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]`)
	// Best-effort ANSI escape sequence stripper (mainly for logs accidentally surfaced in errors).
	reStripANSI = regexp.MustCompile(`[\x1B\x9B][[()#;?]*(?:\d{1,4}(?:;\d{0,4})*)?[0-9A-ORZcf-nqry=><]`)

	reRedactURL = regexp.MustCompile(`(?i)\b(?:https?|postgres(?:ql)?|redis)://[^\s"'<>]+`)

	reRedactBearer = regexp.MustCompile(`(?i)\bbearer\s+[a-z0-9._-]{16,}`)
	reRedactSK     = regexp.MustCompile(`\bsk-[a-z0-9_-]{16,}\b`)
)

var sensitiveKeywords = []string{
	"service suspended",
	"this service has been suspended by its owner",
	"render",
	"onrender.com",
	"suspended",
	"banned",
	"terminated",
}

func ContainsSensitivePublicErrorText(value string) bool {
	text := strings.ToLower(strings.TrimSpace(value))
	if text == "" {
		return false
	}
	for _, k := range sensitiveKeywords {
		if strings.Contains(text, k) {
			return true
		}
	}
	return false
}

func LooksLikeHTML(value string) bool {
	t := strings.TrimSpace(value)
	if t == "" {
		return false
	}
	lower := strings.ToLower(t)
	hasHTMLPrefix := func(s string) bool {
		return strings.HasPrefix(s, "<!doctype") ||
			strings.HasPrefix(s, "<html") ||
			strings.HasPrefix(s, "<head") ||
			strings.HasPrefix(s, "<body")
	}
	if hasHTMLPrefix(lower) {
		return true
	}

	// Some error wrappers prefix the HTML with a short status code / label, e.g.
	// "403 <!doctype html>..." or "API Error: 403 <html...".
	//
	// Treat this as HTML as long as the first '<' appears near the beginning to
	// avoid false positives on arbitrary text.
	if idx := strings.IndexByte(lower, '<'); idx >= 0 && idx <= 64 {
		return hasHTMLPrefix(strings.TrimSpace(lower[idx:]))
	}
	return false
}

func SanitizeMessage(message string, maxLen int) string {
	s := strings.TrimSpace(message)
	if s == "" {
		return ""
	}

	s = reStripControlChars.ReplaceAllString(s, "")
	s = reStripANSI.ReplaceAllString(s, "")

	if LooksLikeHTML(s) {
		return DefaultServiceUnavailableMessage
	}

	s = reRedactURL.ReplaceAllString(s, "(redacted)")
	s = reRedactBearer.ReplaceAllString(s, "Bearer <redacted>")
	s = reRedactSK.ReplaceAllString(s, "sk-<redacted>")

	if ContainsSensitivePublicErrorText(s) {
		return DefaultServiceUnavailableMessage
	}

	if maxLen > 0 && len(s) > maxLen {
		s = truncateUTF8(s, maxLen)
	}
	return s
}

func truncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.ValidString(s[:n]) {
		n--
	}
	if n <= 0 {
		return ""
	}
	return s[:n]
}
