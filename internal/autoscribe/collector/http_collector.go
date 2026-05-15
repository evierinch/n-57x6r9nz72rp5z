package collector

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"
)

type HTTPProbe struct {
	ID              string `json:"id"`
	URL             string `json:"url"`
	Method          string `json:"method,omitempty"`
	ExpectStatusMin int    `json:"expect_status_min,omitempty"`
	ExpectStatusMax int    `json:"expect_status_max,omitempty"`
	TimeoutMS       int    `json:"timeout_ms,omitempty"`
}

type HTTPCollector struct {
	client *http.Client
	probes []HTTPProbe
}

func NewHTTPCollectorFromEnv() *HTTPCollector {
	raw := strings.TrimSpace(getenv("AUTO_SCRIBE_HTTP_PROBES"))
	probes := []HTTPProbe{}
	_ = json.Unmarshal([]byte(raw), &probes)

	clientTimeoutMS := envIntClamp("AUTO_SCRIBE_HTTP_PROBES_CLIENT_TIMEOUT_MS", 5000, 100, 60000)
	return &HTTPCollector{
		client: &http.Client{Timeout: time.Duration(clientTimeoutMS) * time.Millisecond},
		probes: probes,
	}
}

func (c *HTTPCollector) Name() string {
	return "http"
}

func (c *HTTPCollector) Collect(ctx context.Context) ([]Observation, error) {
	if c == nil {
		return nil, errors.New("missing collector")
	}
	if len(c.probes) == 0 {
		details, _ := json.Marshal(map[string]any{"configured": false})
		return []Observation{{
			Severity: "info",
			Source:   "collector/http",
			Summary:  "http probes not configured",
			Details:  details,
		}}, nil
	}

	client := c.client
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}

	out := make([]Observation, 0, len(c.probes))
	var firstErr error
	for _, p := range c.probes {
		obs, err := c.probeOnce(ctx, client, p)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		out = append(out, obs)
	}

	return out, firstErr
}

func (c *HTTPCollector) probeOnce(ctx context.Context, client *http.Client, p HTTPProbe) (Observation, error) {
	id := sanitizeID(p.ID)
	method := strings.TrimSpace(p.Method)
	if method == "" {
		method = http.MethodGet
	}
	min := p.ExpectStatusMin
	max := p.ExpectStatusMax
	if min == 0 {
		min = 200
	}
	if max == 0 {
		max = 299
	}

	reqCtx := ctx
	cancel := func() {}
	if p.TimeoutMS > 0 {
		reqCtx, cancel = context.WithTimeout(ctx, time.Duration(p.TimeoutMS)*time.Millisecond)
	}
	defer cancel()

	start := time.Now()
	req, err := http.NewRequestWithContext(reqCtx, method, p.URL, nil)
	if err != nil {
		return httpObs(id, method, 0, time.Since(start), false, err), err
	}

	resp, err := client.Do(req)
	dur := time.Since(start)
	if err != nil {
		return httpObs(id, method, 0, dur, false, err), err
	}
	_ = resp.Body.Close()

	ok := resp.StatusCode >= min && resp.StatusCode <= max
	if !ok {
		return httpObs(id, method, resp.StatusCode, dur, false, ErrBadStatus), ErrBadStatus
	}
	return httpObs(id, method, resp.StatusCode, dur, true, nil), nil
}

func httpObs(id string, method string, status int, dur time.Duration, ok bool, err error) Observation {
	sev := "info"
	sum := "http ok"
	tags := []string{}
	if !ok || err != nil {
		sev = "warning"
		sum = "http probe failed"
		tags = append(tags, "alert")
	}
	details := map[string]any{
		"probe_id":      id,
		"method":        method,
		"status":        status,
		"ok":            ok,
		"duration_ms":   dur.Milliseconds(),
		"error_type":    ClassifyError(err),
		"error_fp":      fpIfErr(err),
		"target_redact": true,
	}
	b, _ := json.Marshal(details)
	objType := "http_probe"
	objID := id
	return Observation{
		Severity:   sev,
		Source:     "collector/http",
		Summary:    sum,
		Details:    b,
		ObjectType: &objType,
		ObjectID:   &objID,
		Tags:       tags,
	}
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
