package synthetic

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/collector"
)

type Step struct {
	ID              string            `json:"id"`
	URL             string            `json:"url"`
	Method          string            `json:"method,omitempty"`
	Headers         map[string]string `json:"headers,omitempty"`
	TimeoutMS       int               `json:"timeout_ms,omitempty"`
	ExpectStatusMin int               `json:"expect_status_min,omitempty"`
	ExpectStatusMax int               `json:"expect_status_max,omitempty"`

	Idempotent bool `json:"idempotent"`
	Isolated   bool `json:"isolated"`
}

type Result struct {
	StepID string `json:"step_id"`
	OK     bool   `json:"ok"`

	Status     int    `json:"status"`
	DurationMS int64  `json:"duration_ms"`
	Attempt    int    `json:"attempt"`
	ErrorType  string `json:"error_type,omitempty"`
	ErrorFP    string `json:"error_fp,omitempty"`

	TargetRedact bool `json:"target_redact"`
	HeaderRedact bool `json:"header_redact"`
}

type Run struct {
	StartedAt  time.Time `json:"started_at"`
	FinishedAt time.Time `json:"finished_at"`
	OK         bool      `json:"ok"`
	Results    []Result  `json:"results"`
}

type Options struct {
	Client      *http.Client
	MaxAttempts int
}

func StepsFromEnv() ([]Step, error) {
	raw := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_SYNTHETIC_STEPS"))
	if raw == "" {
		return nil, nil
	}
	var steps []Step
	if err := json.Unmarshal([]byte(raw), &steps); err != nil {
		return nil, err
	}
	for _, s := range steps {
		if err := s.Validate(); err != nil {
			return nil, err
		}
	}
	return steps, nil
}

func (s Step) Validate() error {
	if strings.TrimSpace(s.ID) == "" {
		return errors.New("synthetic step id is required")
	}
	if strings.TrimSpace(s.URL) == "" {
		return errors.New("synthetic step url is required")
	}
	// Force explicit acknowledgements: synthetic must be safe by design.
	if !s.Idempotent {
		return errors.New("synthetic step must be idempotent")
	}
	if !s.Isolated {
		return errors.New("synthetic step must use isolated account/context")
	}
	return nil
}

func Execute(ctx context.Context, steps []Step, opt Options) (Run, error) {
	started := time.Now().UTC()
	out := Run{StartedAt: started}
	if len(steps) == 0 {
		out.FinishedAt = time.Now().UTC()
		out.OK = false
		return out, errors.New("no synthetic steps configured")
	}

	maxAttempts := opt.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	if maxAttempts > 3 {
		maxAttempts = 3
	}

	client := opt.Client
	if client == nil {
		client = &http.Client{Timeout: 10 * time.Second}
	}

	results := make([]Result, 0, len(steps))
	var firstErr error
	okCount := 0

	for _, step := range steps {
		r, err := executeStep(ctx, client, step, maxAttempts)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		if r.OK {
			okCount++
		}
		results = append(results, r)
	}

	out.FinishedAt = time.Now().UTC()
	out.Results = results
	out.OK = okCount == len(steps)
	return out, firstErr
}

func executeStep(ctx context.Context, client *http.Client, step Step, maxAttempts int) (Result, error) {
	id := sanitizeID(step.ID)
	method := strings.TrimSpace(step.Method)
	if method == "" {
		method = http.MethodGet
	}

	min := step.ExpectStatusMin
	max := step.ExpectStatusMax
	if min == 0 {
		min = 200
	}
	if max == 0 {
		max = 299
	}

	timeout := step.TimeoutMS
	if timeout <= 0 {
		timeout = 8000
	}
	if timeout < 100 {
		timeout = 100
	}
	if timeout > 60000 {
		timeout = 60000
	}

	// Safety: prevent retry storms by default; allow bounded retries only when explicitly configured.
	attempts := maxAttempts
	if attempts <= 0 {
		attempts = 1
	}

	var lastErr error
	var lastRes Result
	for attempt := 1; attempt <= attempts; attempt++ {
		reqCtx, cancel := context.WithTimeout(ctx, time.Duration(timeout)*time.Millisecond)
		start := time.Now()
		req, err := http.NewRequestWithContext(reqCtx, method, step.URL, nil)
		if err != nil {
			cancel()
			lastErr = err
			lastRes = toResult(id, attempt, 0, time.Since(start), false, err)
			return lastRes, lastErr
		}
		req.Header.Set("X-Auto-Scribe", "1")
		for k, v := range step.Headers {
			val := resolveHeaderValue(v)
			if strings.TrimSpace(val) == "" {
				continue
			}
			req.Header.Set(k, val)
		}

		resp, err := client.Do(req)
		dur := time.Since(start)
		cancel()

		if err != nil {
			lastErr = err
			lastRes = toResult(id, attempt, 0, dur, false, err)
			if attempt < attempts && ctx.Err() == nil {
				continue
			}
			break
		}
		_ = resp.Body.Close()

		ok := resp.StatusCode >= min && resp.StatusCode <= max
		if ok {
			return toResult(id, attempt, resp.StatusCode, dur, true, nil), nil
		}

		lastErr = collector.ErrBadStatus
		lastRes = toResult(id, attempt, resp.StatusCode, dur, false, collector.ErrBadStatus)
		if attempt < attempts && ctx.Err() == nil && (resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500) {
			continue
		}
		break
	}
	if lastErr == nil {
		lastErr = errors.New("synthetic_failed")
	}
	return lastRes, lastErr
}

func toResult(id string, attempt int, status int, dur time.Duration, ok bool, err error) Result {
	r := Result{
		StepID:       id,
		OK:           ok,
		Status:       status,
		DurationMS:   dur.Milliseconds(),
		Attempt:      attempt,
		ErrorType:    collector.ClassifyError(err),
		ErrorFP:      fpIfErr(err),
		TargetRedact: true,
		HeaderRedact: true,
	}
	if ok {
		r.ErrorType = ""
		r.ErrorFP = ""
	}
	return r
}

func fpIfErr(err error) string {
	if err == nil {
		return ""
	}
	return collector.Fingerprint(collector.ClassifyError(err), strings.TrimSpace(err.Error()))
}

func resolveHeaderValue(v string) string {
	s := strings.TrimSpace(v)
	if strings.HasPrefix(strings.ToLower(s), "env:") {
		key := strings.TrimSpace(s[4:])
		return os.Getenv(key)
	}
	return s
}

func sanitizeID(id string) string {
	s := strings.TrimSpace(id)
	if s == "" {
		return "unknown"
	}
	if len(s) > 64 {
		s = s[:64]
	}
	out := make([]rune, 0, len(s))
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			out = append(out, r)
			continue
		}
		out = append(out, '_')
	}
	return string(out)
}
