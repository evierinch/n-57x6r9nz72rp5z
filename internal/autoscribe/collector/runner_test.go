package collector

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

type testCollector struct {
	name string
	fn   func(ctx context.Context) ([]Observation, error)
}

func (c testCollector) Name() string { return c.name }
func (c testCollector) Collect(ctx context.Context) ([]Observation, error) {
	return c.fn(ctx)
}

func TestRunner_TimeoutDoesNotBlockOthers(t *testing.T) {
	slow := testCollector{
		name: "slow",
		fn: func(ctx context.Context) ([]Observation, error) {
			select {
			case <-time.After(200 * time.Millisecond):
				return []Observation{{Severity: "info", Source: "collector/slow", Summary: "done"}}, nil
			case <-ctx.Done():
				return []Observation{{Severity: "warning", Source: "collector/slow", Summary: "timeout", Tags: []string{"alert"}}}, ctx.Err()
			}
		},
	}
	fast := testCollector{
		name: "fast",
		fn: func(ctx context.Context) ([]Observation, error) {
			_ = ctx
			return []Observation{{Severity: "info", Source: "collector/fast", Summary: "ok"}}, nil
		},
	}

	r := NewRunner(Config{Timeout: 30 * time.Millisecond, MaxConcurrency: 4})
	start := time.Now()
	results := r.Run(context.Background(), []Collector{slow, fast})
	elapsed := time.Since(start)

	if elapsed > 150*time.Millisecond {
		t.Fatalf("runner took too long: %v", elapsed)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(results))
	}

	var gotSlow, gotFast bool
	for _, res := range results {
		switch res.Name {
		case "slow":
			gotSlow = true
			if res.OK {
				t.Fatalf("slow should fail")
			}
			if res.ErrorType != "timeout" {
				t.Fatalf("expected timeout, got %q", res.ErrorType)
			}
		case "fast":
			gotFast = true
			if !res.OK {
				t.Fatalf("fast should succeed: %v", res.Err)
			}
		}
	}
	if !gotSlow || !gotFast {
		t.Fatalf("missing results: slow=%v fast=%v", gotSlow, gotFast)
	}
}

func TestRunner_MaxConcurrencyHonored(t *testing.T) {
	var inFlight int32
	var maxObserved int32
	release := make(chan struct{})

	blocking := func(name string) Collector {
		return testCollector{
			name: name,
			fn: func(ctx context.Context) ([]Observation, error) {
				cur := atomic.AddInt32(&inFlight, 1)
				for {
					prev := atomic.LoadInt32(&maxObserved)
					if cur <= prev || atomic.CompareAndSwapInt32(&maxObserved, prev, cur) {
						break
					}
				}
				defer atomic.AddInt32(&inFlight, -1)

				select {
				case <-release:
					return []Observation{{Severity: "info", Source: "collector/" + name, Summary: "ok"}}, nil
				case <-ctx.Done():
					return []Observation{{Severity: "warning", Source: "collector/" + name, Summary: "canceled"}}, ctx.Err()
				}
			},
		}
	}

	r := NewRunner(Config{Timeout: 200 * time.Millisecond, MaxConcurrency: 2})
	done := make(chan []Result, 1)
	go func() {
		done <- r.Run(context.Background(), []Collector{blocking("a"), blocking("b"), blocking("c"), blocking("d")})
	}()

	time.Sleep(30 * time.Millisecond)
	close(release)
	<-done

	if atomic.LoadInt32(&maxObserved) > 2 {
		t.Fatalf("max concurrency exceeded: %d", atomic.LoadInt32(&maxObserved))
	}
}
