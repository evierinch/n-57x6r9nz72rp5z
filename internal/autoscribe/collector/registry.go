package collector

import (
	"errors"
	"sort"
	"strings"
	"sync"
)

type Registry struct {
	mu   sync.RWMutex
	list []Collector
}

func NewRegistry() *Registry {
	return &Registry{}
}

func (r *Registry) Register(c Collector) error {
	if r == nil {
		return errors.New("missing registry")
	}
	if c == nil {
		return errors.New("collector is nil")
	}
	name := strings.TrimSpace(c.Name())
	if name == "" {
		return errors.New("collector name is required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, existing := range r.list {
		if existing != nil && strings.EqualFold(existing.Name(), name) {
			return errors.New("collector already registered")
		}
	}
	r.list = append(r.list, c)
	sort.Slice(r.list, func(i, j int) bool {
		return strings.ToLower(r.list[i].Name()) < strings.ToLower(r.list[j].Name())
	})
	return nil
}

func (r *Registry) List() []Collector {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Collector, 0, len(r.list))
	out = append(out, r.list...)
	return out
}
