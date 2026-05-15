package synthetic

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func syntheticHTTPResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func TestStepsFromEnv_Validate(t *testing.T) {
	t.Setenv("AUTO_SCRIBE_SYNTHETIC_STEPS", `[{"id":"x","url":"http://example.com","idempotent":false,"isolated":true}]`)
	_, err := StepsFromEnv()
	if err == nil {
		t.Fatalf("expected validate error")
	}
}

func TestExecute_OK(t *testing.T) {
	rawURL := "https://synthetic.test/ok"
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.Header.Get("X-Auto-Scribe") != "1" {
			t.Fatalf("missing marker header")
		}
		if r.URL.String() != rawURL {
			return syntheticHTTPResponse(http.StatusNotFound, ""), nil
		}
		return syntheticHTTPResponse(http.StatusNoContent, ""), nil
	})

	steps := []Step{{
		ID:         "s1",
		URL:        rawURL,
		TimeoutMS:  500,
		Idempotent: true,
		Isolated:   true,
	}}

	run, err := Execute(context.Background(), steps, Options{Client: &http.Client{Transport: transport, Timeout: 1 * time.Second}})
	if err != nil {
		t.Fatalf("expected nil err, got %v", err)
	}
	if !run.OK || len(run.Results) != 1 || !run.Results[0].OK {
		t.Fatalf("expected ok run")
	}
	if strings.Contains(run.Results[0].StepID, rawURL) {
		t.Fatalf("should not leak URL")
	}
}

func TestExecute_BadStatus(t *testing.T) {
	rawURL := "https://synthetic.test/bad"
	transport := roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != rawURL {
			return syntheticHTTPResponse(http.StatusNotFound, ""), nil
		}
		return syntheticHTTPResponse(http.StatusInternalServerError, ""), nil
	})

	steps := []Step{{
		ID:         "s2",
		URL:        rawURL,
		TimeoutMS:  500,
		Idempotent: true,
		Isolated:   true,
	}}

	run, err := Execute(context.Background(), steps, Options{Client: &http.Client{Transport: transport, Timeout: 1 * time.Second}})
	if err == nil {
		t.Fatalf("expected err")
	}
	if run.OK {
		t.Fatalf("expected run not ok")
	}
	if len(run.Results) != 1 || run.Results[0].ErrorType == "" {
		t.Fatalf("expected error type")
	}
}
