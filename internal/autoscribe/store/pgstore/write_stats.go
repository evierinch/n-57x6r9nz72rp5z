package pgstore

import (
	"strings"
	"sync"
	"time"
)

var knownWriteKinds = []string{
	"observations.insert",
	"observations.kafka_front",
	"observations.kafka_front_fallback",
	"reports.insert",
	"check_runs.start",
	"check_runs.finish",
	"action_runs.create",
	"action_runs.update",
	"pr_runs.create",
	"pr_runs.update",
	"cleanup.run",
}

type writeStats struct {
	mu            sync.RWMutex
	counts        map[string]int64
	lastWriteKind string
	lastWriteAt   time.Time
}

type WriteStatsSnapshot struct {
	Counts        map[string]int64 `json:"counts"`
	LastWriteKind string           `json:"last_write_kind,omitempty"`
	LastWriteAt   *time.Time       `json:"last_write_at,omitempty"`
}

func (s *Store) WriteStats() WriteStatsSnapshot {
	out := WriteStatsSnapshot{
		Counts: make(map[string]int64, len(knownWriteKinds)),
	}
	for _, kind := range knownWriteKinds {
		out.Counts[kind] = 0
	}
	if s == nil {
		return out
	}

	s.writes.mu.RLock()
	defer s.writes.mu.RUnlock()
	for kind, count := range s.writes.counts {
		out.Counts[kind] = count
	}
	out.LastWriteKind = strings.TrimSpace(s.writes.lastWriteKind)
	if !s.writes.lastWriteAt.IsZero() {
		at := s.writes.lastWriteAt.UTC()
		out.LastWriteAt = &at
	}
	return out
}

func (s *Store) recordWrite(kind string) {
	if s == nil {
		return
	}
	k := strings.TrimSpace(kind)
	if k == "" {
		k = "unknown"
	}
	now := time.Now().UTC()

	s.writes.mu.Lock()
	defer s.writes.mu.Unlock()
	if s.writes.counts == nil {
		s.writes.counts = make(map[string]int64, len(knownWriteKinds)+1)
	}
	s.writes.counts[k]++
	s.writes.lastWriteKind = k
	s.writes.lastWriteAt = now
}
