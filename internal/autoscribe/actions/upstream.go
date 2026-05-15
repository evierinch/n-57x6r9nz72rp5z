package actions

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/collector"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/publicerror"
)

type UpstreamConfig struct {
	BaseURL    string
	AdminKey   string
	Timeout    time.Duration
	HTTPClient *http.Client
}

func UpstreamFromEnv() UpstreamConfig {
	base := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_UPSTREAM_OPS_BASE_URL"))
	key := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_UPSTREAM_ADMIN_KEY"))
	timeoutMS := envIntClamp("AUTO_SCRIBE_UPSTREAM_TIMEOUT_MS", 4000, 250, 60000)
	return UpstreamConfig{
		BaseURL:  strings.TrimRight(base, "/"),
		AdminKey: key,
		Timeout:  time.Duration(timeoutMS) * time.Millisecond,
	}
}

func (c UpstreamConfig) Valid() error {
	if strings.TrimSpace(c.BaseURL) == "" {
		return errors.New("missing upstream base url")
	}
	if _, err := url.Parse(c.BaseURL); err != nil {
		return errors.New("invalid upstream base url")
	}
	if strings.TrimSpace(c.AdminKey) == "" {
		return errors.New("missing upstream admin key")
	}
	return nil
}

type upstreamClient struct {
	baseURL  string
	adminKey string
	http     *http.Client
}

func newUpstreamClient(cfg UpstreamConfig) *upstreamClient {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 4 * time.Second
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: timeout}
	}
	return &upstreamClient{
		baseURL:  strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/"),
		adminKey: strings.TrimSpace(cfg.AdminKey),
		http:     httpClient,
	}
}

func (c *upstreamClient) getJSON(ctx context.Context, path string, out any) (int, error) {
	return c.doJSON(ctx, http.MethodGet, path, nil, out)
}

func (c *upstreamClient) postJSON(ctx context.Context, path string, body any, out any) (int, error) {
	return c.doJSON(ctx, http.MethodPost, path, body, out)
}

func (c *upstreamClient) doJSON(ctx context.Context, method string, path string, body any, out any) (int, error) {
	if c == nil || strings.TrimSpace(c.baseURL) == "" {
		return 0, errors.New("upstream_not_configured")
	}
	u := c.baseURL + "/" + strings.TrimLeft(path, "/")

	var b []byte
	if body != nil {
		b, _ = json.Marshal(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, bytes.NewReader(b))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+c.adminKey)
	req.Header.Set("Content-Type", "application/json")

	res, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = res.Body.Close() }()

	if res.StatusCode < 200 || res.StatusCode >= 300 {
		// Avoid returning any upstream HTML/verbose body.
		switch res.StatusCode {
		case http.StatusUnauthorized, http.StatusForbidden:
			return res.StatusCode, errors.New("upstream_auth_failed")
		default:
			return res.StatusCode, errors.New("upstream_http_" + strconv.Itoa(res.StatusCode))
		}
	}
	if out == nil {
		return res.StatusCode, nil
	}
	dec := json.NewDecoder(res.Body)
	if err := dec.Decode(out); err != nil {
		return res.StatusCode, errors.New("upstream_decode_failed")
	}
	return res.StatusCode, nil
}

func classifyUpstreamErr(err error) (typ string, fp string) {
	if err == nil {
		return "", ""
	}
	typ = collector.ClassifyError(err)
	fp = collector.Fingerprint(typ, publicerror.SanitizeMessage(err.Error(), 200))
	return typ, fp
}

func envIntClamp(key string, fallback int, min int, max int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	if n < min {
		n = min
	}
	if n > max {
		n = max
	}
	return n
}
