package service

import (
	"context"
	"testing"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/mysqlshadow"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/pgstore"
)

type fakeReadShadow struct {
	obs    []pgstore.ObservationRow
	latest *pgstore.ReportRow
	list   []pgstore.ReportRow
	byID   map[int64]*pgstore.ReportRow
	calls  []pgstore.ObservationRow
	top    pgstore.TopErrorsResult
}

func (f *fakeReadShadow) Snapshot() mysqlshadow.Snapshot { return mysqlshadow.Snapshot{} }
func (f *fakeReadShadow) MirrorObservation(context.Context, pgstore.Observation) error { return nil }
func (f *fakeReadShadow) MirrorReport(context.Context, int64, *int64, string, *string, []byte) error {
	return nil
}
func (f *fakeReadShadow) MirrorCheckRunStart(context.Context, pgstore.CheckRun, []byte) error {
	return nil
}
func (f *fakeReadShadow) MirrorCheckRunFinish(context.Context, int64, *bool, string, *string) error {
	return nil
}
func (f *fakeReadShadow) MirrorActionRunCreate(context.Context, int64, *string, *string, string, []byte) error {
	return nil
}
func (f *fakeReadShadow) MirrorActionRunUpdate(context.Context, int64, pgstore.ActionRunUpdate) error {
	return nil
}
func (f *fakeReadShadow) MirrorPRRunCreate(context.Context, int64, pgstore.CreatePRRunParams) error {
	return nil
}
func (f *fakeReadShadow) MirrorPRRunUpdate(context.Context, pgstore.UpdatePRRunResultParams) error {
	return nil
}
func (f *fakeReadShadow) ListObservationShadows(context.Context, pgstore.ObservationListQuery) ([]pgstore.ObservationRow, error) {
	return f.obs, nil
}
func (f *fakeReadShadow) LatestReportShadow(context.Context) (*pgstore.ReportRow, error) {
	return f.latest, nil
}
func (f *fakeReadShadow) ListReportShadows(context.Context, int, int) ([]pgstore.ReportRow, error) {
	return f.list, nil
}
func (f *fakeReadShadow) GetReportShadow(_ context.Context, id int64) (*pgstore.ReportRow, error) {
	return f.byID[id], nil
}
func (f *fakeReadShadow) SearchCallShadows(context.Context, pgstore.CallSearchQuery) ([]pgstore.ObservationRow, error) {
	return f.calls, nil
}
func (f *fakeReadShadow) TopErrorsShadow(context.Context, pgstore.TopErrorsQuery) (pgstore.TopErrorsResult, error) {
	return f.top, nil
}

func TestService_ReadFallbackUsesMySQLShadow(t *testing.T) {
	now := time.Now().UTC()
	rep := &pgstore.ReportRow{ID: 7, CreatedAt: now, Title: "shadow report"}
	shadow := &fakeReadShadow{
		obs: []pgstore.ObservationRow{{ID: 1, ObservedAt: now, Source: "shadow", Summary: "ok"}},
		latest: rep,
		list: []pgstore.ReportRow{*rep},
		byID: map[int64]*pgstore.ReportRow{7: rep},
	}
	svc := New(Deps{MySQLShadow: shadow})

	obs, err := svc.ListObservations(context.Background(), pgstore.ObservationListQuery{})
	if err != nil || len(obs) != 1 || obs[0].Source != "shadow" {
		t.Fatalf("ListObservations obs=%#v err=%v", obs, err)
	}
	latest, err := svc.LatestReport(context.Background())
	if err != nil || latest == nil || latest.ID != 7 {
		t.Fatalf("LatestReport latest=%#v err=%v", latest, err)
	}
	reports, err := svc.ListReports(context.Background(), 10, 0)
	if err != nil || len(reports) != 1 || reports[0].ID != 7 {
		t.Fatalf("ListReports reports=%#v err=%v", reports, err)
	}
	got, err := svc.GetReport(context.Background(), 7)
	if err != nil || got == nil || got.ID != 7 {
		t.Fatalf("GetReport got=%#v err=%v", got, err)
	}
}

func TestService_CallAndErrorFallbackUseMySQLShadow(t *testing.T) {
	now := time.Now().UTC()
	shadow := &fakeReadShadow{
		calls: []pgstore.ObservationRow{{ID: 9, ObservedAt: now, Source: "shadow/call", Summary: "ok"}},
		top: pgstore.TopErrorsResult{
			Since:  now.Add(-time.Minute),
			Until:  now,
			Groups: []pgstore.ErrorGroup{{Key: "k", ErrorType: "timeout", Count: 2}},
		},
	}
	svc := New(Deps{MySQLShadow: shadow})

	calls, err := svc.SearchCalls(context.Background(), pgstore.CallSearchQuery{})
	if err != nil || len(calls) != 1 || calls[0].Source != "shadow/call" {
		t.Fatalf("SearchCalls calls=%#v err=%v", calls, err)
	}
	top, err := svc.TopErrors(context.Background(), pgstore.TopErrorsQuery{})
	if err != nil || len(top.Groups) != 1 || top.Groups[0].ErrorType != "timeout" {
		t.Fatalf("TopErrors top=%#v err=%v", top, err)
	}
	if hits := svc.mysqlReadFallbackHitCount(); hits != 2 {
		t.Fatalf("mysqlReadFallbackHitCount=%d", hits)
	}
}

func TestService_ReadPrimaryUsesMySQLShadowWhenEnabled(t *testing.T) {
	t.Setenv("AUTO_SCRIBE_MYSQL_READ_MODE", "primary_prefer")
	now := time.Now().UTC()
	rep := &pgstore.ReportRow{ID: 11, CreatedAt: now, Title: "mysql primary"}
	shadow := &fakeReadShadow{
		obs: []pgstore.ObservationRow{{ID: 3, ObservedAt: now, Source: "mysql/obs", Summary: "ok"}},
		latest: rep,
		list: []pgstore.ReportRow{*rep},
		byID: map[int64]*pgstore.ReportRow{11: rep},
		calls: []pgstore.ObservationRow{{ID: 4, ObservedAt: now, Source: "mysql/call", Summary: "ok"}},
		top: pgstore.TopErrorsResult{
			Since:  now.Add(-time.Minute),
			Until:  now,
			Groups: []pgstore.ErrorGroup{{Key: "k2", ErrorType: "busy", Count: 1}},
		},
	}
	svc := New(Deps{MySQLShadow: shadow})

	if got := mysqlReadMode(); got != "primary_prefer" {
		t.Fatalf("mysqlReadMode=%q", got)
	}
	if !svc.mysqlReadPrimaryEnabled() {
		t.Fatalf("mysqlReadPrimaryEnabled=false")
	}
	obs, err := svc.ListObservations(context.Background(), pgstore.ObservationListQuery{})
	if err != nil || len(obs) != 1 || obs[0].Source != "mysql/obs" {
		t.Fatalf("ListObservations obs=%#v err=%v", obs, err)
	}
	latest, err := svc.LatestReport(context.Background())
	if err != nil || latest == nil || latest.ID != 11 {
		t.Fatalf("LatestReport latest=%#v err=%v", latest, err)
	}
	reports, err := svc.ListReports(context.Background(), 10, 0)
	if err != nil || len(reports) != 1 || reports[0].ID != 11 {
		t.Fatalf("ListReports reports=%#v err=%v", reports, err)
	}
	got, err := svc.GetReport(context.Background(), 11)
	if err != nil || got == nil || got.ID != 11 {
		t.Fatalf("GetReport got=%#v err=%v", got, err)
	}
	calls, err := svc.SearchCalls(context.Background(), pgstore.CallSearchQuery{})
	if err != nil || len(calls) != 1 || calls[0].Source != "mysql/call" {
		t.Fatalf("SearchCalls calls=%#v err=%v", calls, err)
	}
	top, err := svc.TopErrors(context.Background(), pgstore.TopErrorsQuery{})
	if err != nil || len(top.Groups) != 1 || top.Groups[0].ErrorType != "busy" {
		t.Fatalf("TopErrors top=%#v err=%v", top, err)
	}
}
