package collector

import (
	"context"
	"errors"
	"time"
)

type Collector interface {
	Name() string
	Collect(ctx context.Context) ([]Observation, error)
}

type Observation struct {
	Severity string
	Source   string
	Summary  string
	Details  []byte

	ObjectType *string
	ObjectID   *string
	Tags       []string
}

type Result struct {
	Name      string
	OK        bool
	ErrorType string
	Duration  time.Duration
	Err       error

	Observations []Observation
}

var ErrNotConfigured = errors.New("not_configured")
var ErrBadStatus = errors.New("bad_status")
