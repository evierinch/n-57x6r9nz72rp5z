package httpserver

import (
	"context"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

var draining atomic.Bool
var activeRequests atomic.Int64

func IsDraining() bool {
	return draining.Load()
}

func ActiveRequests() int64 {
	return activeRequests.Load()
}

func TrackRequest(next http.Handler) http.Handler {
	if next == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		})
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		activeRequests.Add(1)
		defer activeRequests.Add(-1)
		next.ServeHTTP(w, r)
	})
}

// Run starts srv and blocks until ctx is cancelled, then performs a graceful shutdown.
func Run(ctx context.Context, srv *http.Server) error {
	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.ListenAndServe()
	}()

	select {
	case <-ctx.Done():
		draining.Store(true)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), time.Duration(shutdownTimeoutSeconds())*time.Second)
		defer cancel()
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = srv.Shutdown(shutdownCtx)
		}()
		waitForActiveRequests(shutdownCtx, 50*time.Millisecond)
		<-done
		return <-errCh
	case err := <-errCh:
		return err
	}
}

func waitForActiveRequests(ctx context.Context, pollInterval time.Duration) bool {
	if ActiveRequests() <= 0 {
		return true
	}
	if pollInterval <= 0 {
		pollInterval = 50 * time.Millisecond
	}
	t := time.NewTicker(pollInterval)
	defer t.Stop()
	for {
		if ActiveRequests() <= 0 {
			return true
		}
		select {
		case <-ctx.Done():
			return ActiveRequests() <= 0
		case <-t.C:
		}
	}
}

func shutdownTimeoutSeconds() int {
	raw := strings.TrimSpace(os.Getenv("SHUTDOWN_TIMEOUT_SECONDS"))
	if raw == "" {
		return 30
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return 30
	}
	if n < 1 {
		return 1
	}
	if n > 600 {
		return 600
	}
	return n
}

// SetDrainingForTest is a test-only helper for packages that need to assert /ready draining semantics.
func SetDrainingForTest(v bool) {
	draining.Store(v)
}

func SetActiveRequestsForTest(v int64) {
	activeRequests.Store(v)
}
