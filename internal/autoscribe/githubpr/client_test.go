package githubpr

import (
	"encoding/base64"
	"strings"
	"testing"
)

func TestParseRepo(t *testing.T) {
	owner, repo, err := parseRepo("evierinch/ccg")
	if err != nil {
		t.Fatalf("parseRepo: %v", err)
	}
	if owner != "evierinch" || repo != "ccg" {
		t.Fatalf("owner=%q repo=%q", owner, repo)
	}
	if _, _, err := parseRepo("bad"); err == nil {
		t.Fatal("expected invalid repo error")
	}
}

func TestAuthHeaderValue(t *testing.T) {
	got := authHeaderValue("tok")
	if !strings.HasPrefix(strings.ToLower(got), "authorization: basic ") {
		t.Fatalf("got=%q", got)
	}
	want := base64.StdEncoding.EncodeToString([]byte("x-access-token:tok"))
	if !strings.Contains(got, want) {
		t.Fatalf("got=%q want contains %q", got, want)
	}
}
