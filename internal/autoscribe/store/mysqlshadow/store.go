package mysqlshadow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	neturl "net/url"
	"reflect"
	"strconv"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/pgstore"
	mysql "github.com/go-sql-driver/mysql"
)

const (
	defaultObservationTable = "as_observations_shadow"
	defaultEventTable       = "as_shadow_events"
	initTimeout             = 10 * time.Second
	schemaTimeout           = 20 * time.Second
	writeTimeout            = 2 * time.Second
)

type Snapshot struct {
	Enabled            bool             `json:"enabled"`
	Table              string           `json:"table,omitempty"`
	EventTable         string           `json:"event_table,omitempty"`
	TotalWrites        int64            `json:"total_writes"`
	TotalDeduped       int64            `json:"total_deduped"`
	TotalWriteFailures int64            `json:"total_write_failures"`
	LastWriteAt        *time.Time       `json:"last_write_at,omitempty"`
	LastErrorType      string           `json:"last_error_type,omitempty"`
	WriteCounts        map[string]int64 `json:"write_counts,omitempty"`
}

type Store struct {
	db         *sql.DB
	table      string
	eventTable string

	mu                 sync.RWMutex
	totalWrites        int64
	totalDeduped       int64
	totalWriteFailures int64
	lastWriteAt        time.Time
	lastErrorType      string
	writeCounts        map[string]int64
}

func NewFromURL(ctx context.Context, rawURL string) (*Store, error) {
	dsn, err := mysqlDSNFromURL(rawURL)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(5 * time.Minute)
	db.SetConnMaxIdleTime(1 * time.Minute)

	pingCtx, cancel := context.WithTimeout(ctx, initTimeout)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, err
	}

	s := &Store{
		db:          db,
		table:       defaultObservationTable,
		eventTable:  defaultEventTable,
		writeCounts: map[string]int64{},
	}
	if err := s.ensureSchema(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) Snapshot() Snapshot {
	out := Snapshot{
		Enabled: false,
	}
	if s == nil || s.db == nil {
		return out
	}

	s.mu.RLock()
	defer s.mu.RUnlock()
	out.Enabled = true
	out.Table = s.table
	out.EventTable = s.eventTable
	out.TotalWrites = s.totalWrites
	out.TotalDeduped = s.totalDeduped
	out.TotalWriteFailures = s.totalWriteFailures
	out.LastErrorType = strings.TrimSpace(s.lastErrorType)
	if len(s.writeCounts) > 0 {
		out.WriteCounts = make(map[string]int64, len(s.writeCounts))
		for k, v := range s.writeCounts {
			out.WriteCounts[k] = v
		}
	}
	if !s.lastWriteAt.IsZero() {
		at := s.lastWriteAt.UTC()
		out.LastWriteAt = &at
	}
	return out
}

func (s *Store) MirrorObservation(ctx context.Context, o pgstore.Observation) error {
	if s == nil || s.db == nil {
		return errors.New("mysql_shadow_not_configured")
	}
	if o.ObservedAt.IsZero() {
		o.ObservedAt = time.Now().UTC()
	}
	sev := strings.TrimSpace(o.Severity)
	if sev == "" {
		sev = "info"
	}
	src := strings.TrimSpace(o.Source)
	sum := strings.TrimSpace(o.Summary)
	if src == "" || sum == "" {
		return errors.New("source_and_summary_required")
	}

	var details any
	if len(o.Details) > 0 {
		details = string(o.Details)
	}
	var objectType any
	if o.ObjectType != nil {
		if v := strings.TrimSpace(*o.ObjectType); v != "" {
			objectType = v
		}
	}
	var objectID any
	if o.ObjectID != nil {
		if v := strings.TrimSpace(*o.ObjectID); v != "" {
			objectID = v
		}
	}
	var tags any
	if len(o.Tags) > 0 {
		b, _ := json.Marshal(o.Tags)
		tags = string(b)
	}

	actx, cancel := context.WithTimeout(ctx, schemaTimeout)
	defer cancel()
	key := observationShadowKey(o)
	res, err := s.db.ExecContext(actx, `
INSERT INTO `+s.table+` (
  shadow_key,
  observed_at,
  severity,
  source,
  summary,
  details_json,
  object_type,
  object_id,
  tags_json
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
ON DUPLICATE KEY UPDATE shadow_key = shadow_key
`, key, o.ObservedAt.UTC(), sev, src, sum, details, objectType, objectID, tags)
	if err != nil {
		s.recordFailure("observations.insert", classifyWriteError(err))
		return err
	}
	if duplicateResult(res) {
		s.recordDuplicate("observations.insert")
		return nil
	}
	s.recordSuccess("observations.insert")
	return nil
}

func (s *Store) MirrorReport(ctx context.Context, reportID int64, checkRunID *int64, title string, bodyMarkdown *string, payloadJSON []byte) error {
	return s.mirrorEvent(ctx, "reports.insert", strconv.FormatInt(reportID, 10), map[string]any{
		"report_id":     reportID,
		"check_run_id":  checkRunID,
		"title":         strings.TrimSpace(title),
		"body_markdown": bodyMarkdown,
		"payload_json":  rawJSON(payloadJSON),
		"target_redact": true,
	})
}

func (s *Store) MirrorCheckRunStart(ctx context.Context, cr pgstore.CheckRun, metaJSON []byte) error {
	return s.mirrorEvent(ctx, "check_runs.start", strconv.FormatInt(cr.ID, 10), map[string]any{
		"check_run_id":  cr.ID,
		"check_type":    strings.TrimSpace(cr.CheckType),
		"status":        strings.TrimSpace(cr.Status),
		"started_at":    cr.StartedAt.UTC().Format(time.RFC3339),
		"meta_json":     rawJSON(metaJSON),
		"target_redact": true,
	})
}

func (s *Store) MirrorCheckRunFinish(ctx context.Context, id int64, qualified *bool, status string, summary *string) error {
	return s.mirrorEvent(ctx, "check_runs.finish", strconv.FormatInt(id, 10), map[string]any{
		"check_run_id": id,
		"qualified":    qualified,
		"status":       strings.TrimSpace(status),
		"summary":      summary,
	})
}

func (s *Store) MirrorActionRunCreate(ctx context.Context, id int64, actorRole *string, actorFP *string, actionType string, planJSON []byte) error {
	return s.mirrorEvent(ctx, "action_runs.create", strconv.FormatInt(id, 10), map[string]any{
		"action_run_id": id,
		"actor_role":    actorRole,
		"actor_fp":      actorFP,
		"action_type":   strings.TrimSpace(actionType),
		"plan_json":     rawJSON(planJSON),
		"target_redact": true,
	})
}

func (s *Store) MirrorActionRunUpdate(ctx context.Context, id int64, upd pgstore.ActionRunUpdate) error {
	return s.mirrorEvent(ctx, "action_runs.update", strconv.FormatInt(id, 10), map[string]any{
		"action_run_id": id,
		"status":        strings.TrimSpace(upd.Status),
		"ok":            upd.OK,
		"error_type":    upd.ErrorType,
		"error_message": upd.ErrorMessage,
		"result_json":   rawJSON(upd.ResultJSON),
		"target_redact": true,
	})
}

func (s *Store) MirrorPRRunCreate(ctx context.Context, id int64, p pgstore.CreatePRRunParams) error {
	return s.mirrorEvent(ctx, "pr_runs.create", strconv.FormatInt(id, 10), map[string]any{
		"pr_run_id":     id,
		"report_id":     p.ReportID,
		"patch_fp":      strings.TrimSpace(p.PatchFP),
		"fingerprint":   p.Fingerprint,
		"provider":      strings.TrimSpace(p.Provider),
		"repo":          strings.TrimSpace(p.Repo),
		"base_branch":   strings.TrimSpace(p.BaseBranch),
		"dedup_key":     strings.TrimSpace(p.DedupKey),
		"payload_json":  rawJSON(p.PayloadJSON),
		"target_redact": true,
	})
}

func (s *Store) MirrorPRRunUpdate(ctx context.Context, p pgstore.UpdatePRRunResultParams) error {
	return s.mirrorEvent(ctx, "pr_runs.update", strconv.FormatInt(p.ID, 10), map[string]any{
		"pr_run_id":     p.ID,
		"status":        strings.TrimSpace(p.Status),
		"head_branch":   p.HeadBranch,
		"pr_number":     p.PRNumber,
		"pr_url":        p.PRURL,
		"payload_json":  rawJSON(p.PayloadJSON),
		"last_sync_at":  p.LastSyncAt,
		"error_type":    p.ErrorType,
		"error_message": p.ErrorMessage,
		"target_redact": true,
	})
}

func (s *Store) ListObservationShadows(ctx context.Context, q pgstore.ObservationListQuery) ([]pgstore.ObservationRow, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("mysql_shadow_not_configured")
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 200
	}
	if limit > 2000 {
		limit = 2000
	}
	offset := q.Offset
	if offset < 0 {
		offset = 0
	}
	if offset > 200000 {
		offset = 200000
	}
	if q.Since.IsZero() {
		q.Since = time.Now().UTC().Add(-1 * time.Hour)
	}
	if q.Until.IsZero() {
		q.Until = time.Now().UTC().Add(5 * time.Second)
	}
	src := nullableStringPtr(q.Source)
	sev := nullableStringPtr(q.Severity)
	tag := nullableStringPtr(q.Tag)
	tagLike := ""
	if q.Tag != nil && strings.TrimSpace(*q.Tag) != "" {
		tagLike = `%\"` + strings.TrimSpace(*q.Tag) + `\"%`
	}

	actx, cancel := context.WithTimeout(ctx, schemaTimeout)
	defer cancel()
	rows, err := s.db.QueryContext(actx, `
SELECT id, observed_at, severity, source, summary, details_json, object_type, object_id, tags_json
FROM `+s.table+`
WHERE observed_at >= ? AND observed_at <= ?
  AND (? IS NULL OR source = ?)
  AND (? IS NULL OR severity = ?)
  AND (? IS NULL OR tags_json LIKE ?)
ORDER BY observed_at DESC
LIMIT ? OFFSET ?
`, q.Since.UTC(), q.Until.UTC(), src, src, sev, sev, tag, tagLike, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]pgstore.ObservationRow, 0, limit)
	for rows.Next() {
		var row pgstore.ObservationRow
		var details sql.NullString
		var objectType sql.NullString
		var objectID sql.NullString
		var tags sql.NullString
		if err := rows.Scan(&row.ID, &row.ObservedAt, &row.Severity, &row.Source, &row.Summary, &details, &objectType, &objectID, &tags); err != nil {
			return nil, err
		}
		if details.Valid {
			row.Details = []byte(details.String)
		}
		if objectType.Valid {
			v := strings.TrimSpace(objectType.String)
			row.ObjectType = &v
		}
		if objectID.Valid {
			v := strings.TrimSpace(objectID.String)
			row.ObjectID = &v
		}
		if tags.Valid && strings.TrimSpace(tags.String) != "" {
			_ = json.Unmarshal([]byte(tags.String), &row.Tags)
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func (s *Store) LatestReportShadow(ctx context.Context) (*pgstore.ReportRow, error) {
	items, err := s.ListReportShadows(ctx, 1, 0)
	if err != nil {
		return nil, err
	}
	if len(items) == 0 {
		return nil, nil
	}
	return &items[0], nil
}

func (s *Store) ListReportShadows(ctx context.Context, limit int, offset int) ([]pgstore.ReportRow, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("mysql_shadow_not_configured")
	}
	lim := limit
	if lim <= 0 {
		lim = 50
	}
	if lim > 500 {
		lim = 500
	}
	off := offset
	if off < 0 {
		off = 0
	}
	if off > 200000 {
		off = 200000
	}

	actx, cancel := context.WithTimeout(ctx, schemaTimeout)
	defer cancel()
	rows, err := s.db.QueryContext(actx, `
SELECT object_id, payload_json, inserted_at
FROM `+s.eventTable+`
WHERE event_kind = 'reports.insert'
ORDER BY inserted_at DESC
LIMIT ? OFFSET ?
`, lim, off)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]pgstore.ReportRow, 0, lim)
	for rows.Next() {
		item, err := scanReportShadow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

func (s *Store) GetReportShadow(ctx context.Context, id int64) (*pgstore.ReportRow, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("mysql_shadow_not_configured")
	}
	actx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	row := s.db.QueryRowContext(actx, `
SELECT object_id, payload_json, inserted_at
FROM `+s.eventTable+`
WHERE event_kind = 'reports.insert' AND object_id = ?
ORDER BY inserted_at DESC
LIMIT 1
`, strconv.FormatInt(id, 10))
	item, err := scanReportShadow(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &item, nil
}

func (s *Store) SearchCallShadows(ctx context.Context, q pgstore.CallSearchQuery) ([]pgstore.ObservationRow, error) {
	limit := q.Limit
	if limit <= 0 {
		limit = 200
	}
	if limit > 2000 {
		limit = 2000
	}
	rows, err := s.ListObservationShadows(ctx, pgstore.ObservationListQuery{
		Since: q.Since,
		Until: q.Until,
		Limit: minInt(limit*10, 5000),
	})
	if err != nil {
		return nil, err
	}
	out := make([]pgstore.ObservationRow, 0, limit)
	for _, row := range rows {
		if !shadowIsCallRow(row) {
			continue
		}
		if q.ObjectID != nil && strings.TrimSpace(*q.ObjectID) != "" {
			if row.ObjectID == nil || strings.TrimSpace(*row.ObjectID) != strings.TrimSpace(*q.ObjectID) {
				continue
			}
		}
		if q.ErrorType != nil && strings.TrimSpace(*q.ErrorType) != "" {
			if shadowDetailString(row.Details, "error_type") != strings.TrimSpace(*q.ErrorType) {
				continue
			}
		}
		if q.TraceOrReq != nil && strings.TrimSpace(*q.TraceOrReq) != "" {
			target := strings.TrimSpace(*q.TraceOrReq)
			if shadowDetailString(row.Details, "trace_id") != target && shadowDetailString(row.Details, "request_id") != target {
				continue
			}
		}
		out = append(out, row)
		if len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (s *Store) TopErrorsShadow(ctx context.Context, q pgstore.TopErrorsQuery) (pgstore.TopErrorsResult, error) {
	limit := q.Limit
	if limit <= 0 {
		limit = 20
	}
	if limit > 200 {
		limit = 200
	}
	if q.Since.IsZero() || q.Until.IsZero() {
		now := time.Now().UTC()
		if q.Until.IsZero() {
			q.Until = now.Add(5 * time.Second)
		}
		if q.Since.IsZero() {
			q.Since = now.Add(-10 * time.Minute)
		}
	}
	window := q.Until.Sub(q.Since)
	prevSince := q.Since.Add(-window)
	prevUntil := q.Since

	currRows, err := s.ListObservationShadows(ctx, pgstore.ObservationListQuery{Since: q.Since, Until: q.Until, Limit: 5000})
	if err != nil {
		return pgstore.TopErrorsResult{}, err
	}
	prevRows, err := s.ListObservationShadows(ctx, pgstore.ObservationListQuery{Since: prevSince, Until: prevUntil, Limit: 5000})
	if err != nil {
		return pgstore.TopErrorsResult{}, err
	}
	curr := shadowTopErrorGroups(currRows, limit)
	prev := shadowTopErrorGroups(prevRows, 5000)
	prevMap := map[string]int64{}
	for _, g := range prev {
		prevMap[g.Key+"|"+g.ErrorType] = g.Count
	}
	for i := range curr {
		curr[i].PrevCount = prevMap[curr[i].Key+"|"+curr[i].ErrorType]
		curr[i].Delta = curr[i].Count - curr[i].PrevCount
	}
	depAlerts := shadowDependencyAlerts(currRows)
	traceSupport := shadowHasTrace(currRows)
	traceGaps := []string{}
	if !traceSupport {
		traceGaps = append(traceGaps, "缺少 trace_id/request_id：请为关键调用写入 correlation id，并在错误 Observation.details 中记录 trace_id/request_id。")
	}
	triage := []string{
		"先看 dependency_alerts：若存在 collector/* 告警，优先处理依赖异常（连接/超时/配额）。",
		"再看 groups：优先处理 count 高且 delta 突增的错误；用 /calls/search 按 object_id/error_type 缩小范围。",
		"若 trace_support=false，按 trace_gaps 补齐最小埋点；若已有 trace_id/request_id，用 /calls/search?trace_id=... 重建链路片段。",
	}
	return pgstore.TopErrorsResult{
		Since:            q.Since,
		Until:            q.Until,
		Groups:           curr,
		DependencyAlerts: depAlerts,
		TraceSupport:     traceSupport,
		TraceGaps:        traceGaps,
		TriageSteps:      triage,
	}, nil
}

func (s *Store) ensureSchema(ctx context.Context) error {
	if s == nil || s.db == nil {
		return errors.New("missing db")
	}
	actx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	_, err := s.db.ExecContext(actx, `
CREATE TABLE IF NOT EXISTS `+s.table+` (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  shadow_key CHAR(64) NULL,
  observed_at DATETIME(6) NOT NULL,
  severity VARCHAR(32) NOT NULL,
  source VARCHAR(255) NOT NULL,
  summary TEXT NOT NULL,
  details_json LONGTEXT NULL,
  object_type VARCHAR(64) NULL,
  object_id VARCHAR(255) NULL,
  tags_json LONGTEXT NULL,
  inserted_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  UNIQUE KEY uniq_shadow_key (shadow_key),
  KEY idx_observed_at (observed_at),
  KEY idx_source_observed_at (source, observed_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
`)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(actx, `
CREATE TABLE IF NOT EXISTS `+s.eventTable+` (
  id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,
  shadow_key CHAR(64) NULL,
  event_kind VARCHAR(64) NOT NULL,
  object_id VARCHAR(64) NULL,
  payload_json LONGTEXT NULL,
  inserted_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  UNIQUE KEY uniq_shadow_key (shadow_key),
  KEY idx_event_kind_inserted_at (event_kind, inserted_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
`)
	if err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, s.table, "shadow_key", "CHAR(64) NULL"); err != nil {
		return err
	}
	if err := s.ensureUniqueIndex(ctx, s.table, "uniq_shadow_key", "shadow_key"); err != nil {
		return err
	}
	if err := s.ensureColumn(ctx, s.eventTable, "shadow_key", "CHAR(64) NULL"); err != nil {
		return err
	}
	return s.ensureUniqueIndex(ctx, s.eventTable, "uniq_shadow_key", "shadow_key")
}

func (s *Store) recordSuccess(kind string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.totalWrites++
	s.lastWriteAt = time.Now().UTC()
	s.lastErrorType = ""
	if s.writeCounts == nil {
		s.writeCounts = map[string]int64{}
	}
	s.writeCounts[strings.TrimSpace(kind)]++
}

func (s *Store) recordDuplicate(kind string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.totalDeduped++
	if s.writeCounts == nil {
		s.writeCounts = map[string]int64{}
	}
	s.writeCounts[strings.TrimSpace(kind)+".duplicate"]++
}

func (s *Store) recordFailure(kind string, errType string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.totalWriteFailures++
	s.lastErrorType = strings.TrimSpace(errType)
	if s.writeCounts == nil {
		s.writeCounts = map[string]int64{}
	}
	s.writeCounts[strings.TrimSpace(kind)+".failed"]++
}

func (s *Store) mirrorEvent(ctx context.Context, kind string, objectID string, payload map[string]any) error {
	if s == nil || s.db == nil {
		return errors.New("mysql_shadow_not_configured")
	}
	data, _ := json.Marshal(payload)
	actx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	key := eventShadowKey(kind, objectID, payload)
	res, err := s.db.ExecContext(actx, `
INSERT INTO `+s.eventTable+` (shadow_key, event_kind, object_id, payload_json)
VALUES (?, ?, ?, ?)
ON DUPLICATE KEY UPDATE shadow_key = shadow_key
`, key, strings.TrimSpace(kind), strings.TrimSpace(objectID), string(data))
	if err != nil {
		s.recordFailure(kind, classifyWriteError(err))
		return err
	}
	if duplicateResult(res) {
		s.recordDuplicate(kind)
		return nil
	}
	s.recordSuccess(kind)
	return nil
}

func (s *Store) ensureColumn(ctx context.Context, table string, column string, ddl string) error {
	if s == nil || s.db == nil {
		return errors.New("missing db")
	}
	actx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	var count int
	if err := s.db.QueryRowContext(actx, `
SELECT COUNT(*)
FROM information_schema.columns
WHERE table_schema = DATABASE()
  AND table_name = ?
  AND column_name = ?
`, table, column).Scan(&count); err != nil {
		return err
	}
	if count > 0 {
		return nil
	}
	_, err := s.db.ExecContext(actx, fmt.Sprintf("ALTER TABLE %s ADD COLUMN %s %s", table, column, ddl))
	return err
}

func (s *Store) ensureUniqueIndex(ctx context.Context, table string, index string, column string) error {
	if s == nil || s.db == nil {
		return errors.New("missing db")
	}
	actx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	var count int
	if err := s.db.QueryRowContext(actx, `
SELECT COUNT(*)
FROM information_schema.statistics
WHERE table_schema = DATABASE()
  AND table_name = ?
  AND index_name = ?
`, table, index).Scan(&count); err != nil {
		return err
	}
	if count > 0 {
		return nil
	}
	_, err := s.db.ExecContext(actx, fmt.Sprintf("ALTER TABLE %s ADD UNIQUE KEY %s (%s)", table, index, column))
	return err
}

func duplicateResult(res sql.Result) bool {
	if res == nil {
		return false
	}
	affected, err := res.RowsAffected()
	if err != nil {
		return false
	}
	return affected > 1
}

func observationShadowKey(o pgstore.Observation) string {
	observedAt := time.Time{}
	if !o.ObservedAt.IsZero() {
		observedAt = o.ObservedAt.UTC()
	}
	sum := strings.Join([]string{
		observedAt.Format(time.RFC3339Nano),
		strings.TrimSpace(o.Severity),
		strings.TrimSpace(o.Source),
		strings.TrimSpace(o.Summary),
		string(o.Details),
		derefTrim(o.ObjectType),
		derefTrim(o.ObjectID),
		strings.Join(o.Tags, "\x1f"),
	}, "\x1e")
	return sha256Hex(sum)
}

func eventShadowKey(kind string, objectID string, payload map[string]any) string {
	return sha256Hex(strings.TrimSpace(kind) + "\x1e" + strings.TrimSpace(objectID) + "\x1e" + canonicalJSON(payload))
}

func canonicalJSON(v any) string {
	var buf bytes.Buffer
	writeCanonicalJSON(&buf, v)
	return buf.String()
}

func writeCanonicalJSON(buf *bytes.Buffer, v any) {
	switch t := v.(type) {
	case nil:
		buf.WriteString("null")
	case string:
		raw, _ := json.Marshal(t)
		buf.Write(raw)
	case bool:
		if t {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case float64:
		raw, _ := json.Marshal(t)
		buf.Write(raw)
	case []string:
		buf.WriteByte('[')
		for i, item := range t {
			if i > 0 {
				buf.WriteByte(',')
			}
			raw, _ := json.Marshal(item)
			buf.Write(raw)
		}
		buf.WriteByte(']')
	case json.RawMessage:
		if len(t) == 0 {
			buf.WriteString("null")
			return
		}
		var decoded any
		if json.Unmarshal(t, &decoded) == nil {
			writeCanonicalJSON(buf, decoded)
			return
		}
		raw, _ := json.Marshal(string(t))
		buf.Write(raw)
	case map[string]any:
		keys := make([]string, 0, len(t))
		for k := range t {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			keyJSON, _ := json.Marshal(k)
			buf.Write(keyJSON)
			buf.WriteByte(':')
			writeCanonicalJSON(buf, t[k])
		}
		buf.WriteByte('}')
	case []any:
		buf.WriteByte('[')
		for i, item := range t {
			if i > 0 {
				buf.WriteByte(',')
			}
			writeCanonicalJSON(buf, item)
		}
		buf.WriteByte(']')
	default:
		rv := reflect.ValueOf(v)
		if rv.IsValid() && (rv.Kind() == reflect.Pointer || rv.Kind() == reflect.Interface) {
			if rv.IsNil() {
				buf.WriteString("null")
				return
			}
			writeCanonicalJSON(buf, rv.Elem().Interface())
			return
		}
		raw, err := json.Marshal(v)
		if err != nil {
			buf.WriteString("null")
			return
		}
		var decoded any
		if json.Unmarshal(raw, &decoded) == nil {
			writeCanonicalJSON(buf, decoded)
			return
		}
		buf.Write(raw)
	}
}

func derefTrim(v *string) string {
	if v == nil {
		return ""
	}
	return strings.TrimSpace(*v)
}

func sha256Hex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])
}

func rawJSON(b []byte) any {
	if len(b) == 0 {
		return nil
	}
	return json.RawMessage(b)
}

func nullableStringPtr(v *string) any {
	if v == nil {
		return nil
	}
	s := strings.TrimSpace(*v)
	if s == "" {
		return nil
	}
	return s
}

func scanReportShadow(scanner interface {
	Scan(dest ...any) error
}) (pgstore.ReportRow, error) {
	var objectID sql.NullString
	var payloadJSON sql.NullString
	var insertedAt time.Time
	if err := scanner.Scan(&objectID, &payloadJSON, &insertedAt); err != nil {
		return pgstore.ReportRow{}, err
	}
	var payload struct {
		ReportID     int64            `json:"report_id"`
		CheckRunID   *int64           `json:"check_run_id,omitempty"`
		Title        string           `json:"title"`
		BodyMarkdown *string          `json:"body_markdown,omitempty"`
		PayloadJSON  json.RawMessage  `json:"payload_json,omitempty"`
	}
	if payloadJSON.Valid && strings.TrimSpace(payloadJSON.String) != "" {
		_ = json.Unmarshal([]byte(payloadJSON.String), &payload)
	}
	out := pgstore.ReportRow{
		ID:           payload.ReportID,
		CreatedAt:    insertedAt.UTC(),
		CheckRunID:   payload.CheckRunID,
		Title:        strings.TrimSpace(payload.Title),
		BodyMarkdown: payload.BodyMarkdown,
	}
	if len(payload.PayloadJSON) > 0 {
		out.Payload = append([]byte(nil), payload.PayloadJSON...)
	}
	if out.ID == 0 && objectID.Valid {
		if n, err := strconv.ParseInt(strings.TrimSpace(objectID.String), 10, 64); err == nil {
			out.ID = n
		}
	}
	return out, nil
}

func shadowIsCallRow(row pgstore.ObservationRow) bool {
	if row.ObjectType != nil {
		switch strings.TrimSpace(*row.ObjectType) {
		case "http_probe", "synthetic_step":
			return true
		}
	}
	return hasTag(row.Tags, "call")
}

func shadowDetailString(raw []byte, key string) string {
	if len(raw) == 0 || strings.TrimSpace(key) == "" {
		return ""
	}
	var m map[string]any
	if json.Unmarshal(raw, &m) != nil {
		return ""
	}
	if v, ok := m[key].(string); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

func shadowTopErrorGroups(rows []pgstore.ObservationRow, limit int) []pgstore.ErrorGroup {
	type agg struct {
		group pgstore.ErrorGroup
		srcs  map[string]struct{}
	}
	m := map[string]*agg{}
	for _, row := range rows {
		if row.Severity != "warning" && row.Severity != "error" && !hasTag(row.Tags, "alert") {
			continue
		}
		key := shadowDetailString(row.Details, "error_fp")
		if key == "" {
			key = strings.TrimSpace(row.Summary)
		}
		errType := shadowDetailString(row.Details, "error_type")
		if errType == "" {
			errType = "unknown"
		}
		compound := key + "|" + errType
		a := m[compound]
		if a == nil {
			a = &agg{group: pgstore.ErrorGroup{Key: key, ErrorType: errType}, srcs: map[string]struct{}{}}
			m[compound] = a
		}
		a.group.Count++
		if row.ObservedAt.After(a.group.LastSeen) {
			a.group.LastSeen = row.ObservedAt
		}
		if src := strings.TrimSpace(row.Source); src != "" {
			a.srcs[src] = struct{}{}
		}
	}
	out := make([]pgstore.ErrorGroup, 0, len(m))
	for _, a := range m {
		for src := range a.srcs {
			a.group.Sources = append(a.group.Sources, src)
		}
		sort.Strings(a.group.Sources)
		out = append(out, a.group)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Count == out[j].Count {
			return out[i].LastSeen.After(out[j].LastSeen)
		}
		return out[i].Count > out[j].Count
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out
}

func shadowDependencyAlerts(rows []pgstore.ObservationRow) map[string]int64 {
	out := map[string]int64{}
	for _, row := range rows {
		if !strings.HasPrefix(strings.TrimSpace(row.Source), "collector/") || !hasTag(row.Tags, "alert") {
			continue
		}
		out[strings.TrimSpace(row.Source)]++
	}
	return out
}

func shadowHasTrace(rows []pgstore.ObservationRow) bool {
	for _, row := range rows {
		if shadowDetailString(row.Details, "trace_id") != "" || shadowDetailString(row.Details, "request_id") != "" {
			return true
		}
	}
	return false
}

func hasTag(tags []string, target string) bool {
	want := strings.TrimSpace(target)
	if want == "" {
		return false
	}
	for _, tag := range tags {
		if strings.TrimSpace(tag) == want {
			return true
		}
	}
	return false
}

func minInt(a int, b int) int {
	if a < b {
		return a
	}
	return b
}

func mysqlDSNFromURL(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", errors.New("mysql url is required")
	}
	if !strings.Contains(s, "://") {
		cfg, err := mysql.ParseDSN(s)
		if err != nil {
			return "", err
		}
		if cfg.DBName == "" {
			return "", errors.New("missing db name")
		}
		if cfg.TLSConfig == "" {
			cfg.TLSConfig = "true"
		}
		cfg.ParseTime = true
		return cfg.FormatDSN(), nil
	}

	u, err := neturl.Parse(s)
	if err != nil {
		return "", err
	}
	if strings.ToLower(strings.TrimSpace(u.Scheme)) != "mysql" {
		return "", errors.New("unsupported mysql scheme")
	}
	host := strings.TrimSpace(u.Host)
	if host == "" {
		return "", errors.New("missing mysql host")
	}
	if _, _, err := net.SplitHostPort(host); err != nil {
		host = net.JoinHostPort(host, "3306")
	}
	dbName := strings.Trim(strings.TrimSpace(u.Path), "/")
	if dbName == "" {
		return "", errors.New("missing mysql db name")
	}

	cfg := mysql.NewConfig()
	cfg.Net = "tcp"
	cfg.Addr = host
	cfg.DBName = dbName
	cfg.ParseTime = true
	cfg.User = strings.TrimSpace(u.User.Username())
	if pw, ok := u.User.Password(); ok {
		cfg.Passwd = pw
	}
	cfg.Params = map[string]string{
		"charset": "utf8mb4",
	}
	if tlsMode := mysqlTLSMode(u.Query()); tlsMode != "" {
		cfg.TLSConfig = tlsMode
	}
	return cfg.FormatDSN(), nil
}

func mysqlTLSMode(q neturl.Values) string {
	raw := strings.ToLower(strings.TrimSpace(q.Get("ssl-mode")))
	switch raw {
	case "", "require", "required":
		return "skip-verify"
	case "preferred":
		return "preferred"
	case "verify_ca", "verify_identity", "true":
		return "true"
	case "disable", "false":
		return ""
	default:
		return "skip-verify"
	}
}

func classifyWriteError(err error) string {
	if err == nil {
		return ""
	}
	msg := strings.ToLower(strings.TrimSpace(err.Error()))
	switch {
	case strings.Contains(msg, "deadline exceeded"), strings.Contains(msg, "timeout"):
		return "timeout"
	case strings.Contains(msg, "connection refused"), strings.Contains(msg, "no such host"), strings.Contains(msg, "dial tcp"):
		return "connect_failed"
	default:
		return "write_failed"
	}
}
