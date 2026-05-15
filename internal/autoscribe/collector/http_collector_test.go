package collector

import (
	"context"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func collectorHTTPResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func TestHTTPCollector_NotConfigured(t *testing.T) {
	t.Setenv("AUTO_SCRIBE_HTTP_PROBES", "")
	c := NewHTTPCollectorFromEnv()
	obs, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("expected nil err, got %v", err)
	}
	if len(obs) != 1 {
		t.Fatalf("expected 1 observation, got %d", len(obs))
	}
	if obs[0].Severity != "info" {
		t.Fatalf("expected info, got %q", obs[0].Severity)
	}
}

func TestHTTPCollector_RedactsURL(t *testing.T) {
	rawURL := "https://api-1.test/health"
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != rawURL {
			return collectorHTTPResponse(http.StatusNotFound, ""), nil
		}
		return collectorHTTPResponse(http.StatusNoContent, ""), nil
	})

	c := &HTTPCollector{
		client: &http.Client{Transport: transport},
		probes: []HTTPProbe{{ID: "api-1", URL: rawURL, TimeoutMS: 200}},
	}
	obs, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("expected nil err, got %v", err)
	}
	if len(obs) != 1 {
		t.Fatalf("expected 1 observation, got %d", len(obs))
	}
	if strings.Contains(string(obs[0].Details), rawURL) || strings.Contains(string(obs[0].Details), "api-1.test") {
		t.Fatalf("details should not include URL")
	}
}

func TestHTTPCollector_BadStatus(t *testing.T) {
	rawURL := "https://api-2.test/x"
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != rawURL {
			return collectorHTTPResponse(http.StatusNotFound, ""), nil
		}
		return collectorHTTPResponse(http.StatusInternalServerError, ""), nil
	})

	c := &HTTPCollector{
		client: &http.Client{Transport: transport},
		probes: []HTTPProbe{{ID: "api-2", URL: rawURL, TimeoutMS: 200}},
	}
	obs, err := c.Collect(context.Background())
	if err == nil {
		t.Fatalf("expected err")
	}
	if !strings.Contains(ClassifyError(err), "bad_status") && !strings.Contains(err.Error(), "bad_status") {
		// ErrBadStatus is a sentinel; this ensures classification remains stable.
		t.Fatalf("expected bad_status, got %v (%q)", err, ClassifyError(err))
	}
	if len(obs) != 1 || obs[0].Severity != "warning" {
		t.Fatalf("expected warning observation")
	}
}

func TestHTTPCollector_UsesEnvClientTimeout(t *testing.T) {
	// Just ensure parsing doesn't panic.
	_ = os.Setenv("AUTO_SCRIBE_HTTP_PROBES_CLIENT_TIMEOUT_MS", "1234")
	t.Cleanup(func() { _ = os.Unsetenv("AUTO_SCRIBE_HTTP_PROBES_CLIENT_TIMEOUT_MS") })
	t.Setenv("AUTO_SCRIBE_HTTP_PROBES", `[]`)
	_ = NewHTTPCollectorFromEnv()
}
