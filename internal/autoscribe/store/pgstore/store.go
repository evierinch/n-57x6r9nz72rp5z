package pgstore

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/platform/postgres"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Store struct {
	pool   *pgxpool.Pool
	schema string
	writes writeStats

	observationMirror ObservationMirror
	observationFront  ObservationFront
}

type ObservationMirror interface {
	MirrorObservation(ctx context.Context, o Observation) error
	MirrorReport(ctx context.Context, reportID int64, checkRunID *int64, title string, bodyMarkdown *string, payloadJSON []byte) error
	MirrorCheckRunStart(ctx context.Context, cr CheckRun, metaJSON []byte) error
	MirrorCheckRunFinish(ctx context.Context, id int64, qualified *bool, status string, summary *string) error
	MirrorActionRunCreate(ctx context.Context, id int64, actorRole *string, actorFP *string, actionType string, planJSON []byte) error
	MirrorActionRunUpdate(ctx context.Context, id int64, upd ActionRunUpdate) error
	MirrorPRRunCreate(ctx context.Context, id int64, p CreatePRRunParams) error
	MirrorPRRunUpdate(ctx context.Context, p UpdatePRRunResultParams) error
}

type ObservationFront interface {
	EnqueueObservation(ctx context.Context, o Observation) error
}

func New(pool *pgxpool.Pool) *Store {
	return NewWithSchema(pool, "public")
}

func NewWithSchema(pool *pgxpool.Pool, schema string) *Store {
	s := strings.TrimSpace(schema)
	if s == "" {
		s = "public"
	}
	return &Store{pool: pool, schema: s}
}

func (s *Store) Pool() *pgxpool.Pool {
	if s == nil {
		return nil
	}
	return s.pool
}

func (s *Store) SetObservationMirror(m ObservationMirror) {
	if s == nil {
		return
	}
	s.observationMirror = m
}

func (s *Store) SetObservationFront(f ObservationFront) {
	if s == nil {
		return
	}
	s.observationFront = f
}

func (s *Store) EnsureSchema(ctx context.Context) error {
	if s == nil || s.pool == nil {
		return errors.New("missing pool")
	}
	_, err := s.pool.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS `+quoteIdent(s.schema))
	if err != nil {
		return err
	}

	// Ensure migration table exists (idempotent).
	if _, err := s.pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS `+s.table("as_migrations")+` (version INT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`); err != nil {
		return err
	}

	applied, err := s.listAppliedVersions(ctx)
	if err != nil {
		return err
	}

	pending := make([]migration, 0, len(migrations))
	for _, m := range migrations {
		if _, ok := applied[m.Version]; ok {
			continue
		}
		pending = append(pending, m)
	}
	sort.Slice(pending, func(i, j int) bool { return pending[i].Version < pending[j].Version })

	for _, m := range pending {
		if err := s.applyMigration(ctx, m); err != nil {
			return fmt.Errorf("migration v%d failed: %w", m.Version, err)
		}
	}
	return nil
}

func (s *Store) applyMigration(ctx context.Context, m migration) error {
	if s == nil || s.pool == nil {
		return errors.New("missing pool")
	}
	if strings.TrimSpace(m.UpSQL) == "" {
		return errors.New("missing up sql")
	}
	return postgres.WithTx(ctx, s.pool, pgx.TxOptions{}, func(ctx context.Context, tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SET LOCAL search_path TO `+quoteIdent(s.schema)); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, m.UpSQL); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO as_migrations(version) VALUES ($1) ON CONFLICT (version) DO NOTHING`, m.Version)
		return err
	})
}

func (s *Store) listAppliedVersions(ctx context.Context) (map[int]struct{}, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("missing pool")
	}
	rows, err := s.pool.Query(ctx, `SELECT version FROM `+s.table("as_migrations")+` ORDER BY version ASC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := map[int]struct{}{}
	for rows.Next() {
		var v int
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out[v] = struct{}{}
	}
	return out, rows.Err()
}

type CheckRun struct {
	ID        int64
	CheckType string
	Status    string
	StartedAt time.Time
}

func (s *Store) StartCheckRun(ctx context.Context, checkType string, metaJSON []byte) (*CheckRun, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("missing pool")
	}
	ct := strings.TrimSpace(checkType)
	if ct == "" {
		return nil, errors.New("check_type is required")
	}
	var meta any
	if len(metaJSON) > 0 {
		meta = metaJSON
	}
	row := s.pool.QueryRow(ctx, `
INSERT INTO `+s.table("as_check_runs")+` (check_type, status, started_at, meta)
VALUES ($1, 'running', NOW(), $2)
RETURNING id, check_type, status, started_at
`, ct, meta)

	var out CheckRun
	if err := row.Scan(&out.ID, &out.CheckType, &out.Status, &out.StartedAt); err != nil {
		return nil, err
	}
	s.recordWrite("check_runs.start")
	s.mirrorCheckRunStart(ctx, out, metaJSON)
	return &out, nil
}

func (s *Store) FinishCheckRun(ctx context.Context, id int64, qualified *bool, status string, summary *string) error {
	if s == nil || s.pool == nil {
		return errors.New("missing pool")
	}
	if id <= 0 {
		return errors.New("id must be > 0")
	}
	st := strings.TrimSpace(status)
	if st == "" {
		st = "finished"
	}
	_, err := s.pool.Exec(ctx, `
UPDATE `+s.table("as_check_runs")+`
SET status = $2,
    finished_at = NOW(),
    qualified = $3,
    summary = $4
WHERE id = $1
`, id, st, qualified, summary)
	if err == nil {
		s.recordWrite("check_runs.finish")
		s.mirrorCheckRunFinish(ctx, id, qualified, st, summary)
	}
	return err
}

type Observation struct {
	ObservedAt time.Time
	Severity   string
	Source     string
	Summary    string
	Details    []byte
	ObjectType *string
	ObjectID   *string
	Tags       []string
}

func (s *Store) InsertObservation(ctx context.Context, o Observation) error {
	if s == nil || s.pool == nil {
		return errors.New("missing pool")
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
		return errors.New("source and summary are required")
	}
	if s.observationFront != nil && !skipObservationFront(ctx) {
		if err := s.observationFront.EnqueueObservation(ctx, o); err == nil {
			s.recordWrite("observations.kafka_front")
			return nil
		} else {
			s.recordWrite("observations.kafka_front_fallback")
		}
	}
	var details any
	if len(o.Details) > 0 {
		details = o.Details
	}
	_, err := s.pool.Exec(ctx, `
INSERT INTO `+s.table("as_observations")+` (
  observed_at, severity, source, summary, details, object_type, object_id, tags
) VALUES (
  $1, $2, $3, $4, $5, $6, $7, $8
)
`, o.ObservedAt, sev, src, sum, details, o.ObjectType, o.ObjectID, o.Tags)
	if err == nil {
		s.recordWrite("observations.insert")
		s.mirrorObservation(ctx, o)
	}
	return err
}

type observationCtxKey string

const skipObservationFrontKey observationCtxKey = "skipObservationFront"

func WithSkipObservationFront(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, skipObservationFrontKey, true)
}

func skipObservationFront(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(skipObservationFrontKey).(bool)
	return v
}

type CleanupResult struct {
	DeletedObservations int64
	DeletedCheckRuns    int64
}

func (s *Store) Cleanup(ctx context.Context, retentionDays int) (CleanupResult, error) {
	if s == nil || s.pool == nil {
		return CleanupResult{}, errors.New("missing pool")
	}
	days := retentionDays
	if days <= 0 {
		days = 14
	}
	window := time.Duration(days) * 24 * time.Hour
	before := time.Now().UTC().Add(-window)

	var out CleanupResult
	if cmd, err := s.pool.Exec(ctx, `DELETE FROM `+s.table("as_observations")+` WHERE observed_at < $1`, before); err == nil {
		out.DeletedObservations = cmd.RowsAffected()
	} else {
		return out, err
	}
	if cmd, err := s.pool.Exec(ctx, `DELETE FROM `+s.table("as_check_runs")+` WHERE created_at < $1`, before); err == nil {
		out.DeletedCheckRuns = cmd.RowsAffected()
	} else {
		return out, err
	}
	s.recordWrite("cleanup.run")
	return out, nil
}

type Report struct {
	ID        int64
	CreatedAt time.Time
	Title     string
}

func (s *Store) InsertReport(ctx context.Context, checkRunID *int64, title string, bodyMarkdown *string, payloadJSON []byte) (int64, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("missing pool")
	}
	t := strings.TrimSpace(title)
	if t == "" {
		return 0, errors.New("title is required")
	}
	var cr any
	if checkRunID != nil && *checkRunID > 0 {
		cr = *checkRunID
	}
	var body any
	if bodyMarkdown != nil && strings.TrimSpace(*bodyMarkdown) != "" {
		body = *bodyMarkdown
	}
	var payload any
	if len(payloadJSON) > 0 {
		payload = payloadJSON
	}
	row := s.pool.QueryRow(ctx, `
INSERT INTO `+s.table("as_reports")+` (check_run_id, title, body_markdown, payload)
VALUES ($1, $2, $3, $4)
RETURNING id
`, cr, t, body, payload)
	var id int64
	if err := row.Scan(&id); err != nil {
		return 0, err
	}
	s.recordWrite("reports.insert")
	s.mirrorReport(ctx, id, checkRunID, t, bodyMarkdown, payloadJSON)
	return id, nil
}

func (s *Store) CountObservationsWithTagSince(ctx context.Context, tag string, since time.Time) (int64, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("missing pool")
	}
	t := strings.TrimSpace(tag)
	if t == "" {
		return 0, errors.New("tag is required")
	}
	row := s.pool.QueryRow(ctx, `
SELECT COUNT(*)
FROM `+s.table("as_observations")+`
WHERE observed_at >= $1
  AND tags @> ARRAY[$2]::text[]
`, since, t)
	var n int64
	if err := row.Scan(&n); err != nil {
		return 0, err
	}
	return n, nil
}

func (s *Store) table(name string) string {
	return quoteIdent(s.schema) + "." + quoteIdent(name)
}

func quoteIdent(v string) string {
	return pgx.Identifier{strings.TrimSpace(v)}.Sanitize()
}

func (s *Store) mirrorObservation(ctx context.Context, o Observation) {
	if s == nil || s.observationMirror == nil {
		return
	}
	_ = s.observationMirror.MirrorObservation(ctx, o)
}

func (s *Store) mirrorReport(ctx context.Context, reportID int64, checkRunID *int64, title string, bodyMarkdown *string, payloadJSON []byte) {
	if s == nil || s.observationMirror == nil {
		return
	}
	_ = s.observationMirror.MirrorReport(ctx, reportID, checkRunID, title, bodyMarkdown, payloadJSON)
}

func (s *Store) mirrorCheckRunStart(ctx context.Context, cr CheckRun, metaJSON []byte) {
	if s == nil || s.observationMirror == nil {
		return
	}
	_ = s.observationMirror.MirrorCheckRunStart(ctx, cr, metaJSON)
}

func (s *Store) mirrorCheckRunFinish(ctx context.Context, id int64, qualified *bool, status string, summary *string) {
	if s == nil || s.observationMirror == nil {
		return
	}
	_ = s.observationMirror.MirrorCheckRunFinish(ctx, id, qualified, status, summary)
}

func (s *Store) mirrorActionRunCreate(ctx context.Context, id int64, actorRole *string, actorFP *string, actionType string, planJSON []byte) {
	if s == nil || s.observationMirror == nil {
		return
	}
	_ = s.observationMirror.MirrorActionRunCreate(ctx, id, actorRole, actorFP, actionType, planJSON)
}

func (s *Store) mirrorActionRunUpdate(ctx context.Context, id int64, upd ActionRunUpdate) {
	if s == nil || s.observationMirror == nil {
		return
	}
	_ = s.observationMirror.MirrorActionRunUpdate(ctx, id, upd)
}

func (s *Store) mirrorPRRunCreate(ctx context.Context, id int64, p CreatePRRunParams) {
	if s == nil || s.observationMirror == nil {
		return
	}
	_ = s.observationMirror.MirrorPRRunCreate(ctx, id, p)
}

func (s *Store) mirrorPRRunUpdate(ctx context.Context, p UpdatePRRunResultParams) {
	if s == nil || s.observationMirror == nil {
		return
	}
	_ = s.observationMirror.MirrorPRRunUpdate(ctx, p)
}
