package pgstore

import (
	"context"
	"errors"
	"testing"
)

func TestStore_WriteStatsTracksWriteKinds(t *testing.T) {
	store := &Store{}

	store.recordWrite("observations.insert")
	store.recordWrite("observations.insert")
	store.recordWrite("reports.insert")

	stats := store.WriteStats()
	if got := stats.Counts["observations.insert"]; got != 2 {
		t.Fatalf("observations.insert=%d", got)
	}
	if got := stats.Counts["reports.insert"]; got != 1 {
		t.Fatalf("reports.insert=%d", got)
	}
	if got := stats.Counts["pr_runs.create"]; got != 0 {
		t.Fatalf("pr_runs.create=%d", got)
	}
	if stats.LastWriteKind != "reports.insert" {
		t.Fatalf("last_write_kind=%q", stats.LastWriteKind)
	}
	if stats.LastWriteAt == nil || stats.LastWriteAt.IsZero() {
		t.Fatalf("last_write_at missing: %#v", stats.LastWriteAt)
	}
}

type fakeObservationMirror struct {
	calls int
	last  Observation
	err   error
}

func (f *fakeObservationMirror) MirrorObservation(_ context.Context, o Observation) error {
	f.calls++
	f.last = o
	return f.err
}
func (f *fakeObservationMirror) MirrorReport(context.Context, int64, *int64, string, *string, []byte) error {
	return f.err
}
func (f *fakeObservationMirror) MirrorCheckRunStart(context.Context, CheckRun, []byte) error {
	return f.err
}
func (f *fakeObservationMirror) MirrorCheckRunFinish(context.Context, int64, *bool, string, *string) error {
	return f.err
}
func (f *fakeObservationMirror) MirrorActionRunCreate(context.Context, int64, *string, *string, string, []byte) error {
	return f.err
}
func (f *fakeObservationMirror) MirrorActionRunUpdate(context.Context, int64, ActionRunUpdate) error {
	return f.err
}
func (f *fakeObservationMirror) MirrorPRRunCreate(context.Context, int64, CreatePRRunParams) error {
	return f.err
}
func (f *fakeObservationMirror) MirrorPRRunUpdate(context.Context, UpdatePRRunResultParams) error {
	return f.err
}

func TestStore_MirrorObservationSwallowsErrors(t *testing.T) {
	store := &Store{}
	mirror := &fakeObservationMirror{err: errors.New("boom")}
	store.SetObservationMirror(mirror)

	store.mirrorObservation(context.Background(), Observation{
		Source:  "test",
		Summary: "mirror me",
	})

	if mirror.calls != 1 {
		t.Fatalf("calls=%d", mirror.calls)
	}
	if mirror.last.Source != "test" {
		t.Fatalf("last=%#v", mirror.last)
	}
}
