package neon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const DefaultBaseURL = "https://console.neon.tech/api/v2"

type Project struct {
	ID           string `json:"id"`
	Name         string `json:"name"`
	ActiveTime   int64  `json:"active_time"`
	QuotaResetAt string `json:"quota_reset_at"`
}

type Client struct {
	baseURL string
	apiKey  string
	orgID   string
	http    *http.Client
}

func NewClient(baseURL string, apiKey string, orgID string, httpClient *http.Client) *Client {
	b := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if b == "" {
		b = DefaultBaseURL
	}
	c := httpClient
	if c == nil {
		c = &http.Client{Timeout: 6 * time.Second}
	}
	return &Client{
		baseURL: b,
		apiKey:  strings.TrimSpace(apiKey),
		orgID:   strings.TrimSpace(orgID),
		http:    c,
	}
}

func (c *Client) ListProjects(ctx context.Context) ([]Project, error) {
	if c == nil {
		return nil, errors.New("neon client is nil")
	}
	if strings.TrimSpace(c.apiKey) == "" {
		return nil, errors.New("neon api key missing")
	}
	if strings.TrimSpace(c.orgID) == "" {
		return nil, errors.New("neon org id missing")
	}

	u, err := url.Parse(c.baseURL + "/projects")
	if err != nil {
		return nil, errors.New("neon base url invalid")
	}
	q := u.Query()
	q.Set("org_id", c.orgID)
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.apiKey)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", "ccg-auto-scribe/1.0")

	res, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()

	if res.StatusCode < 200 || res.StatusCode >= 300 {
		// Avoid leaking upstream body (may contain internal metadata).
		_, _ = io.CopyN(io.Discard, res.Body, 512)
		return nil, fmt.Errorf("neon_http_%d", res.StatusCode)
	}

	var parsed struct {
		Projects []Project `json:"projects"`
	}
	dec := json.NewDecoder(res.Body)
	if err := dec.Decode(&parsed); err != nil {
		return nil, errors.New("neon_decode_failed")
	}
	return parsed.Projects, nil
}

