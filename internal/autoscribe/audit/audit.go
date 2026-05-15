package audit

import (
	"sync"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/authz"
)

type Event struct {
	At      string        `json:"at"`
	Actor   authz.Actor   `json:"actor"`
	Action  string        `json:"action"`
	OK      bool          `json:"ok"`
	Code    string        `json:"code,omitempty"`
	Message string        `json:"message,omitempty"`
	Meta    map[string]any `json:"meta,omitempty"`
}

type Log struct {
	mu    sync.RWMutex
	buf   []Event
	next  int
	count int
}

func New(capacity int) *Log {
	if capacity <= 0 {
		capacity = 2000
	}
	return &Log{buf: make([]Event, capacity)}
}

func (l *Log) Add(actor authz.Actor, action string, ok bool, code string, msg string, meta map[string]any) {
	if l == nil {
		return
	}
	at := time.Now().UTC().Format(time.RFC3339)
	e := Event{
		At:      at,
		Actor:   actor,
		Action:  action,
		OK:      ok,
		Code:    code,
		Message: msg,
		Meta:    meta,
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.buf[l.next] = e
	l.next = (l.next + 1) % len(l.buf)
	if l.count < len(l.buf) {
		l.count++
	}
}

func (l *Log) List(limit int) []Event {
	if l == nil {
		return []Event{}
	}
	if limit <= 0 {
		limit = 200
	}
	l.mu.RLock()
	defer l.mu.RUnlock()

	n := l.count
	if limit < n {
		n = limit
	}
	out := make([]Event, 0, n)
	if n == 0 {
		return out
	}

	// Oldest index.
	start := l.next - l.count
	for start < 0 {
		start += len(l.buf)
	}

	// Collect last n events.
	skip := l.count - n
	for i := 0; i < l.count; i++ {
		idx := (start + i) % len(l.buf)
		if i < skip {
			continue
		}
		out = append(out, l.buf[idx])
	}
	return out
}

