package collector

import (
	"context"
	"testing"
)

func TestResourceCollector_Collect(t *testing.T) {
	c := NewResourceCollector()
	obs, err := c.Collect(context.Background())
	if err != nil {
		t.Fatalf("expected nil err, got %v", err)
	}
	if len(obs) != 1 {
		t.Fatalf("expected 1 observation, got %d", len(obs))
	}
	if obs[0].Source == "" || obs[0].Summary == "" {
		t.Fatalf("expected source/summary")
	}
}
