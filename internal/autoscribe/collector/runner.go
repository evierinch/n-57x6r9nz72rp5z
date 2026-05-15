package collector

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net"
	"net/url"
	"strings"
	"sync"
	"time"
)

type Config struct {
	Timeout        time.Duration
	MaxConcurrency int
}

type Runner struct {
	timeout        time.Duration
	maxConcurrency int
}

func NewRunner(cfg Config) *Runner {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	maxC := cfg.MaxConcurrency
	if maxC <= 0 {
		maxC = 4
	}
	if maxC > 32 {
		maxC = 32
	}
	return &Runner{
		timeout:        timeout,
		maxConcurrency: maxC,
	}
}

func (r *Runner) Config() Config {
	if r == nil {
		return Config{}
	}
	return Config{Timeout: r.timeout, MaxConcurrency: r.maxConcurrency}
}

func (r *Runner) Run(ctx context.Context, collectors []Collector) []Result {
	if r == nil || len(collectors) == 0 {
		return nil
	}

	sem := make(chan struct{}, r.maxConcurrency)
	results := make([]Result, 0, len(collectors))
	resCh := make(chan Result, len(collectors))

	var wg sync.WaitGroup
	for _, c := range collectors {
		c := c
		if c == nil {
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			start := time.Now()
			cctx, cancel := context.WithTimeout(ctx, r.timeout)
			defer cancel()

			obs, err := c.Collect(cctx)
			dur := time.Since(start)

			errType := ClassifyError(err)
			ok := err == nil
			resCh <- Result{
				Name:         strings.TrimSpace(c.Name()),
				OK:           ok,
				ErrorType:    errType,
				Duration:     dur,
				Err:          err,
				Observations: obs,
			}
		}()
	}

	wg.Wait()
	close(resCh)
	for r := range resCh {
		results = append(results, r)
	}

	// Stable order for UI/tests.
	sortResults(results)
	return results
}

func sortResults(results []Result) {
	if len(results) <= 1 {
		return
	}
	// local sort to avoid importing sort in multiple files
	for i := 0; i < len(results)-1; i++ {
		for j := i + 1; j < len(results); j++ {
			if strings.ToLower(results[j].Name) < strings.ToLower(results[i].Name) {
				results[i], results[j] = results[j], results[i]
			}
		}
	}
}

func ClassifyError(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	if errors.Is(err, ErrNotConfigured) {
		return "not_configured"
	}
	if errors.Is(err, ErrBadStatus) {
		return "bad_status"
	}

	var uerr *url.Error
	if errors.As(err, &uerr) {
		if uerr.Timeout() {
			return "timeout"
		}
	}

	var nerr net.Error
	if errors.As(err, &nerr) {
		if nerr.Timeout() {
			return "timeout"
		}
		return "network"
	}

	var dnserr *net.DNSError
	if errors.As(err, &dnserr) {
		return "dns"
	}

	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "connection refused"):
		return "connect_refused"
	case strings.Contains(msg, "no such host"):
		return "dns"
	case strings.Contains(msg, "tls"):
		return "tls"
	case strings.Contains(msg, "unauthorized") || strings.Contains(msg, "forbidden"):
		return "auth"
	}
	return "unknown"
}

func Fingerprint(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		if strings.TrimSpace(p) == "" {
			continue
		}
		_, _ = h.Write([]byte(p))
		_, _ = h.Write([]byte{0})
	}
	sum := h.Sum(nil)
	return hex.EncodeToString(sum[:8])
}
