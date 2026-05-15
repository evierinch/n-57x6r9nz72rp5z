package pgstore

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type ObservationRow struct {
	ID         int64     `json:"id"`
	ObservedAt time.Time `json:"observed_at"`
	Severity   string    `json:"severity"`
	Source     string    `json:"source"`
	Summary    string    `json:"summary"`
	Details    []byte    `json:"details,omitempty"`
	ObjectType *string   `json:"object_type,omitempty"`
	ObjectID   *string   `json:"object_id,omitempty"`
	Tags       []string  `json:"tags,omitempty"`
}

type ObservationListQuery struct {
	Since  time.Time
	Until  time.Time
	Limit  int
	Offset int

	Source   *string
	Severity *string
	Tag      *string
}

func (s *Store) ListObservations(ctx context.Context, q ObservationListQuery) ([]ObservationRow, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("missing pool")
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

	var src any
	if q.Source != nil && strings.TrimSpace(*q.Source) != "" {
		src = strings.TrimSpace(*q.Source)
	}
	var sev any
	if q.Severity != nil && strings.TrimSpace(*q.Severity) != "" {
		sev = strings.TrimSpace(*q.Severity)
	}
	var tag any
	if q.Tag != nil && strings.TrimSpace(*q.Tag) != "" {
		tag = strings.TrimSpace(*q.Tag)
	}

	rows, err := s.pool.Query(ctx, `
SELECT id, observed_at, severity, source, summary, details, object_type, object_id, tags
FROM `+s.table("as_observations")+`
WHERE observed_at >= $1 AND observed_at <= $2
  AND ($3::text IS NULL OR source = $3)
  AND ($4::text IS NULL OR severity = $4)
  AND ($5::text IS NULL OR tags @> ARRAY[$5]::text[])
ORDER BY observed_at DESC
LIMIT $6 OFFSET $7
`, q.Since, q.Until, src, sev, tag, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]ObservationRow, 0, limit)
	for rows.Next() {
		var row ObservationRow
		var details []byte
		if err := rows.Scan(&row.ID, &row.ObservedAt, &row.Severity, &row.Source, &row.Summary, &details, &row.ObjectType, &row.ObjectID, &row.Tags); err != nil {
			return nil, err
		}
		row.Details = details
		out = append(out, row)
	}
	return out, rows.Err()
}

type CallSearchQuery struct {
	Since time.Time
	Until time.Time
	Limit int

	ObjectID   *string
	ErrorType  *string
	TraceOrReq *string
}

func (s *Store) SearchCalls(ctx context.Context, q CallSearchQuery) ([]ObservationRow, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("missing pool")
	}
	limit := q.Limit
	if limit <= 0 {
		limit = 200
	}
	if limit > 2000 {
		limit = 2000
	}

	if q.Since.IsZero() {
		q.Since = time.Now().UTC().Add(-10 * time.Minute)
	}
	if q.Until.IsZero() {
		q.Until = time.Now().UTC().Add(5 * time.Second)
	}

	var objectID any
	if q.ObjectID != nil && strings.TrimSpace(*q.ObjectID) != "" {
		objectID = strings.TrimSpace(*q.ObjectID)
	}
	var errType any
	if q.ErrorType != nil && strings.TrimSpace(*q.ErrorType) != "" {
		errType = strings.TrimSpace(*q.ErrorType)
	}
	var trace any
	if q.TraceOrReq != nil && strings.TrimSpace(*q.TraceOrReq) != "" {
		trace = strings.TrimSpace(*q.TraceOrReq)
	}

	rows, err := s.pool.Query(ctx, `
SELECT id, observed_at, severity, source, summary, details, object_type, object_id, tags
FROM `+s.table("as_observations")+`
WHERE observed_at >= $1 AND observed_at <= $2
  AND (
    object_type IN ('http_probe', 'synthetic_step')
    OR tags @> ARRAY['call']::text[]
  )
  AND ($3::text IS NULL OR object_id = $3)
  AND ($4::text IS NULL OR (details->>'error_type') = $4)
  AND (
    $5::text IS NULL OR
    (details->>'trace_id') = $5 OR
    (details->>'request_id') = $5
  )
ORDER BY observed_at DESC
LIMIT $6
`, q.Since, q.Until, objectID, errType, trace, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]ObservationRow, 0, limit)
	for rows.Next() {
		var row ObservationRow
		var details []byte
		if err := rows.Scan(&row.ID, &row.ObservedAt, &row.Severity, &row.Source, &row.Summary, &details, &row.ObjectType, &row.ObjectID, &row.Tags); err != nil {
			return nil, err
		}
		row.Details = details
		out = append(out, row)
	}
	return out, rows.Err()
}

type ErrorGroup struct {
	Key       string    `json:"key"`
	ErrorType string    `json:"error_type"`
	Count     int64     `json:"count"`
	PrevCount int64     `json:"prev_count"`
	Delta     int64     `json:"delta"`
	LastSeen  time.Time `json:"last_seen"`
	Sources   []string  `json:"sources,omitempty"`
}

type TopErrorsQuery struct {
	Since time.Time
	Until time.Time
	Limit int
}

type TopErrorsResult struct {
	Since time.Time `json:"since"`
	Until time.Time `json:"until"`

	Groups []ErrorGroup `json:"groups"`

	DependencyAlerts map[string]int64 `json:"dependency_alerts,omitempty"`

	TraceSupport bool     `json:"trace_support"`
	TraceGaps    []string `json:"trace_gaps,omitempty"`

	TriageSteps []string `json:"triage_steps,omitempty"`
}

type ReportRow struct {
	ID           int64     `json:"id"`
	CreatedAt    time.Time `json:"created_at"`
	CheckRunID   *int64    `json:"check_run_id,omitempty"`
	Title        string    `json:"title"`
	BodyMarkdown *string   `json:"body_markdown,omitempty"`
	Payload      []byte    `json:"payload,omitempty"`
}

func (s *Store) LatestReport(ctx context.Context) (*ReportRow, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("missing pool")
	}
	row := s.pool.QueryRow(ctx, `
SELECT id, created_at, check_run_id, title, body_markdown, payload
FROM `+s.table("as_reports")+`
ORDER BY created_at DESC
LIMIT 1
`)
	var out ReportRow
	var payload []byte
	if err := row.Scan(&out.ID, &out.CreatedAt, &out.CheckRunID, &out.Title, &out.BodyMarkdown, &payload); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	out.Payload = payload
	return &out, nil
}

func (s *Store) ListReports(ctx context.Context, limit int, offset int) ([]ReportRow, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("missing pool")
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
	rows, err := s.pool.Query(ctx, `
SELECT id, created_at, check_run_id, title, NULL::text AS body_markdown, NULL::jsonb AS payload
FROM `+s.table("as_reports")+`
ORDER BY created_at DESC
LIMIT $1 OFFSET $2
`, lim, off)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]ReportRow, 0, lim)
	for rows.Next() {
		var r ReportRow
		var payload []byte
		if err := rows.Scan(&r.ID, &r.CreatedAt, &r.CheckRunID, &r.Title, &r.BodyMarkdown, &payload); err != nil {
			return nil, err
		}
		r.Payload = payload
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) GetReport(ctx context.Context, id int64) (*ReportRow, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("missing pool")
	}
	if id <= 0 {
		return nil, errors.New("id must be > 0")
	}
	row := s.pool.QueryRow(ctx, `
SELECT id, created_at, check_run_id, title, body_markdown, payload
FROM `+s.table("as_reports")+`
WHERE id = $1
`, id)
	var out ReportRow
	var payload []byte
	if err := row.Scan(&out.ID, &out.CreatedAt, &out.CheckRunID, &out.Title, &out.BodyMarkdown, &payload); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	out.Payload = payload
	return &out, nil
}

type ActionRunRow struct {
	ID           int64     `json:"id"`
	RequestedAt  time.Time `json:"requested_at"`
	ActorRole    *string   `json:"actor_role,omitempty"`
	ActorFP      *string   `json:"actor_fp,omitempty"`
	ActionType   string    `json:"action_type"`
	Status       string    `json:"status"`
	OK           *bool     `json:"ok,omitempty"`
	ErrorType    *string   `json:"error_type,omitempty"`
	ErrorMessage *string   `json:"error_message,omitempty"`
	Plan         []byte    `json:"plan,omitempty"`
	Result       []byte    `json:"result,omitempty"`
}

func (s *Store) ListActionRuns(ctx context.Context, since time.Time, until time.Time, limit int) ([]ActionRunRow, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("missing pool")
	}
	lim := limit
	if lim <= 0 {
		lim = 200
	}
	if lim > 2000 {
		lim = 2000
	}
	if since.IsZero() {
		since = time.Now().UTC().Add(-1 * time.Hour)
	}
	if until.IsZero() {
		until = time.Now().UTC().Add(5 * time.Second)
	}

	rows, err := s.pool.Query(ctx, `
SELECT id, requested_at, actor_role, actor_fp, action_type, status, ok, error_type, error_message, plan, result
FROM `+s.table("as_action_runs")+`
WHERE requested_at >= $1 AND requested_at <= $2
ORDER BY requested_at DESC
LIMIT $3
`, since, until, lim)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]ActionRunRow, 0, lim)
	for rows.Next() {
		var r ActionRunRow
		var plan []byte
		var result []byte
		if err := rows.Scan(&r.ID, &r.RequestedAt, &r.ActorRole, &r.ActorFP, &r.ActionType, &r.Status, &r.OK, &r.ErrorType, &r.ErrorMessage, &plan, &result); err != nil {
			return nil, err
		}
		r.Plan = plan
		r.Result = result
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) TopErrors(ctx context.Context, q TopErrorsQuery) (TopErrorsResult, error) {
	if s == nil || s.pool == nil {
		return TopErrorsResult{}, errors.New("missing pool")
	}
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

	curr, err := s.topErrorsWindow(ctx, q.Since, q.Until, limit)
	if err != nil {
		return TopErrorsResult{}, err
	}
	prev, err := s.topErrorsWindow(ctx, prevSince, prevUntil, 5000)
	if err != nil {
		return TopErrorsResult{}, err
	}
	prevMap := map[string]int64{}
	for _, g := range prev {
		prevMap[g.Key+"|"+g.ErrorType] = g.Count
	}

	out := make([]ErrorGroup, 0, len(curr))
	for _, g := range curr {
		prevCount := prevMap[g.Key+"|"+g.ErrorType]
		g.PrevCount = prevCount
		g.Delta = g.Count - prevCount
		out = append(out, g)
	}

	depAlerts, _ := s.countDependencyAlerts(ctx, q.Since, q.Until)

	traceSupport, _ := s.windowHasTrace(ctx, q.Since, q.Until)
	traceGaps := []string{}
	if !traceSupport {
		traceGaps = append(traceGaps, "缺少 trace_id/request_id：请为关键调用写入 correlation id，并在错误 Observation.details 中记录 trace_id/request_id。")
	}

	triage := []string{
		"先看 dependency_alerts：若存在 collector/* 告警，优先处理依赖异常（连接/超时/配额）。",
		"再看 groups：优先处理 count 高且 delta 突增的错误；用 /calls/search 按 object_id/error_type 缩小范围。",
		"若 trace_support=false，按 trace_gaps 补齐最小埋点；若已有 trace_id/request_id，用 /calls/search?trace_id=... 重建链路片段。",
	}

	return TopErrorsResult{
		Since:            q.Since,
		Until:            q.Until,
		Groups:           out,
		DependencyAlerts: depAlerts,
		TraceSupport:     traceSupport,
		TraceGaps:        traceGaps,
		TriageSteps:      triage,
	}, nil
}

func (s *Store) topErrorsWindow(ctx context.Context, since time.Time, until time.Time, limit int) ([]ErrorGroup, error) {
	rows, err := s.pool.Query(ctx, `
SELECT
  COALESCE(NULLIF(details->>'error_fp',''), summary) AS k,
  COALESCE(NULLIF(details->>'error_type',''), 'unknown') AS t,
  COUNT(*) AS cnt,
  MAX(observed_at) AS last_seen,
  ARRAY_AGG(DISTINCT source) AS sources
FROM `+s.table("as_observations")+`
WHERE observed_at >= $1 AND observed_at <= $2
  AND (
    severity IN ('warning','error')
    OR tags @> ARRAY['alert']::text[]
  )
GROUP BY 1, 2
ORDER BY cnt DESC
LIMIT $3
`, since, until, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make([]ErrorGroup, 0, limit)
	for rows.Next() {
		var g ErrorGroup
		if err := rows.Scan(&g.Key, &g.ErrorType, &g.Count, &g.LastSeen, &g.Sources); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

func (s *Store) countDependencyAlerts(ctx context.Context, since time.Time, until time.Time) (map[string]int64, error) {
	rows, err := s.pool.Query(ctx, `
SELECT source, COUNT(*) AS cnt
FROM `+s.table("as_observations")+`
WHERE observed_at >= $1 AND observed_at <= $2
  AND source LIKE 'collector/%'
  AND tags @> ARRAY['alert']::text[]
GROUP BY source
ORDER BY cnt DESC
LIMIT 50
`, since, until)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := map[string]int64{}
	for rows.Next() {
		var src string
		var cnt int64
		if err := rows.Scan(&src, &cnt); err != nil {
			return nil, err
		}
		out[src] = cnt
	}
	return out, rows.Err()
}

func (s *Store) windowHasTrace(ctx context.Context, since time.Time, until time.Time) (bool, error) {
	row := s.pool.QueryRow(ctx, `
SELECT EXISTS (
  SELECT 1
  FROM `+s.table("as_observations")+`
  WHERE observed_at >= $1 AND observed_at <= $2
    AND (
      (details ? 'trace_id')
      OR (details ? 'request_id')
    )
  LIMIT 1
)
`, since, until)
	var ok bool
	if err := row.Scan(&ok); err != nil {
		return false, err
	}
	return ok, nil
}

func (s *Store) LatestObservationBySource(ctx context.Context, source string) (*ObservationRow, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("missing pool")
	}
	src := strings.TrimSpace(source)
	if src == "" {
		return nil, errors.New("source is required")
	}
	row := s.pool.QueryRow(ctx, `
SELECT id, observed_at, severity, source, summary, details, object_type, object_id, tags
FROM `+s.table("as_observations")+`
WHERE source = $1
ORDER BY observed_at DESC
LIMIT 1
`, src)
	var out ObservationRow
	var details []byte
	if err := row.Scan(&out.ID, &out.ObservedAt, &out.Severity, &out.Source, &out.Summary, &details, &out.ObjectType, &out.ObjectID, &out.Tags); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	out.Details = details
	return &out, nil
}
