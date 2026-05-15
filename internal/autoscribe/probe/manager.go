package probe

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/platform/publicerror"
)

type Provider struct {
	Name       string
	BaseURL    string
	APIKey     string
	ThirdParty bool
}

type Status struct {
	Name       string `json:"name"`
	ThirdParty bool   `json:"third_party"`

	BaseURLSet bool   `json:"base_url_set"`
	BaseURLFP  string `json:"base_url_fp,omitempty"`

	KeySet bool   `json:"key_set"`
	KeyFP  string `json:"key_fp,omitempty"`
	KeyLen int    `json:"key_len,omitempty"`

	LastProbeAt     *string `json:"last_probe_at,omitempty"`
	LastOK          bool    `json:"last_ok"`
	SuccessCount    int64   `json:"success_count"`
	FailureCount    int64   `json:"failure_count"`
	LastErrorType   string  `json:"last_error_type,omitempty"`
	LastErrorDetail string  `json:"last_error_detail,omitempty"`
}

type Manager struct {
	http     *http.Client
	interval time.Duration

	mu        sync.RWMutex
	providers []Provider
	status    map[string]*Status
}

func FromEnv() []Provider {
	openaiBase := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_OPENAI_BASE_URL"))
	if openaiBase == "" {
		openaiBase = "https://api.openai.com"
	}
	codexBase := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_CODEX_BASE_URL"))
	if codexBase == "" {
		codexBase = openaiBase
	}
	searchBase := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_SEARCH_BASE_URL"))

	return []Provider{
		{
			Name:       "openai",
			BaseURL:    openaiBase,
			APIKey:     strings.TrimSpace(os.Getenv("AUTO_SCRIBE_OPENAI_API_KEY")),
			ThirdParty: false,
		},
		{
			Name:       "codex",
			BaseURL:    codexBase,
			APIKey:     strings.TrimSpace(os.Getenv("AUTO_SCRIBE_CODEX_API_KEY")),
			ThirdParty: false,
		},
		{
			Name:       "search",
			BaseURL:    searchBase,
			APIKey:     strings.TrimSpace(os.Getenv("AUTO_SCRIBE_SEARCH_API_KEY")),
			ThirdParty: true,
		},
	}
}

func New(providers []Provider, interval time.Duration) *Manager {
	if interval <= 0 {
		interval = 5 * time.Minute
	}
	m := &Manager{
		http: &http.Client{
			Timeout: 8 * time.Second,
		},
		interval:  interval,
		providers: providers,
		status:    map[string]*Status{},
	}
	for _, p := range providers {
		st := &Status{
			Name:       p.Name,
			ThirdParty: p.ThirdParty,
			BaseURLSet: strings.TrimSpace(p.BaseURL) != "",
			KeySet:     strings.TrimSpace(p.APIKey) != "",
			KeyLen:     len(strings.TrimSpace(p.APIKey)),
		}
		if st.BaseURLSet {
			st.BaseURLFP = fingerprint(p.BaseURL)
		}
		if st.KeySet {
			st.KeyFP = fingerprint(p.APIKey)
		}
		m.status[p.Name] = st
	}
	return m
}

func (m *Manager) Start(ctx context.Context) {
	if m == nil {
		return
	}
	go func() {
		_ = m.ProbeOnce(ctx)
		t := time.NewTicker(m.interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				_ = m.ProbeOnce(ctx)
			}
		}
	}()
}

func (m *Manager) List() []Status {
	if m == nil {
		return []Status{}
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	out := make([]Status, 0, len(m.status))
	for _, p := range m.providers {
		if st, ok := m.status[p.Name]; ok && st != nil {
			out = append(out, *st)
		}
	}
	return out
}

func (m *Manager) ProbeOnce(ctx context.Context) error {
	if m == nil {
		return nil
	}
	for _, p := range m.providers {
		m.probeProvider(ctx, p)
	}
	return nil
}

func (m *Manager) probeProvider(ctx context.Context, p Provider) {
	now := time.Now().UTC().Format(time.RFC3339)

	setResult := func(ok bool, typ string, detail string) {
		detail = publicerror.SanitizeMessage(detail, 200)
		m.mu.Lock()
		defer m.mu.Unlock()
		st := m.status[p.Name]
		if st == nil {
			st = &Status{Name: p.Name, ThirdParty: p.ThirdParty}
			m.status[p.Name] = st
		}
		st.LastProbeAt = &now
		st.LastOK = ok
		if ok {
			st.SuccessCount++
			st.LastErrorType = ""
			st.LastErrorDetail = ""
		} else {
			st.FailureCount++
			st.LastErrorType = strings.TrimSpace(typ)
			st.LastErrorDetail = strings.TrimSpace(detail)
		}
	}

	base := strings.TrimSpace(p.BaseURL)
	key := strings.TrimSpace(p.APIKey)
	if base == "" || key == "" {
		setResult(false, "MISCONFIG", "missing base_url or api_key")
		return
	}
	u, err := url.Parse(base)
	if err != nil || u.Scheme == "" || u.Host == "" {
		setResult(false, "MISCONFIG", "invalid base_url")
		return
	}

	endpoint := strings.TrimRight(base, "/") + "/v1/models"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		setResult(false, "INTERNAL", err.Error())
		return
	}
	req.Header.Set("Authorization", "Bearer "+key)

	resp, err := m.http.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			setResult(false, "TIMEOUT", err.Error())
			return
		}
		setResult(false, "NETWORK", err.Error())
		return
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode <= 299:
		setResult(true, "", "")
	case resp.StatusCode == 401 || resp.StatusCode == 403:
		setResult(false, "UNAUTHORIZED", fmt.Sprintf("status=%d", resp.StatusCode))
	case resp.StatusCode == 429:
		setResult(false, "RATE_LIMITED", fmt.Sprintf("status=%d", resp.StatusCode))
	case resp.StatusCode >= 500:
		setResult(false, "UPSTREAM_5XX", fmt.Sprintf("status=%d", resp.StatusCode))
	default:
		setResult(false, "BAD_RESPONSE", fmt.Sprintf("status=%d", resp.StatusCode))
	}
}

func fingerprint(input string) string {
	s := strings.TrimSpace(input)
	if s == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:12]
}
