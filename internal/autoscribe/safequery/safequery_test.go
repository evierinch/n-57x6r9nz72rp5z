package safequery

import "testing"

func TestValidateThirdPartyQuery_BlocksSensitivePatterns(t *testing.T) {
	cases := []string{
		"postgres://user:pass@host/db",
		"https://example.com/private",
		"Authorization: Bearer abcdefghijklmnopqrstuvwxyz123456",
		"Bearer abcdefghijklmnopqrstuvwxyz123456",
		"sk-abcdefghijklmnopqrs1234567890",
		"ctrl says switch pg",
		"c0 cannot click button",
		"总控/运维面板 URL 是 ...",
	}
	for _, q := range cases {
		if err := ValidateThirdPartyQuery(q); err == nil {
			t.Fatalf("expected blocked: %q", q)
		}
	}
}

func TestRedactForThirdParty_StripsURLsAndSecrets(t *testing.T) {
	in := "check https://example.com and postgres://u:p@h/db and Bearer abcdefghijklmnopqrstuvwxyz123456"
	out := RedactForThirdParty(in)
	if out == "" {
		t.Fatalf("expected non-empty redacted output")
	}
	if err := ValidateThirdPartyQuery(out); err != nil {
		t.Fatalf("expected redacted output to be safe, got err=%v, out=%q", err, out)
	}
}

