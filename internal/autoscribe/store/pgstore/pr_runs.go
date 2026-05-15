package pgstore

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
)

type PRRunRow struct {
	ID           int64      `json:"id"`
	CreatedAt    time.Time  `json:"created_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
	ReportID     int64      `json:"report_id"`
	PatchFP      string     `json:"patch_fp"`
	Fingerprint  *string    `json:"fingerprint,omitempty"`
	Provider     string     `json:"provider"`
	Repo         string     `json:"repo"`
	BaseBranch   string     `json:"base_branch"`
	HeadBranch   *string    `json:"head_branch,omitempty"`
	PRNumber     *int       `json:"pr_number,omitempty"`
	PRURL        *string    `json:"pr_url,omitempty"`
	Status       string     `json:"status"`
	DedupKey     string     `json:"dedup_key"`
	ErrorType    *string    `json:"error_type,omitempty"`
	ErrorMessage *string    `json:"error_message,omitempty"`
	Payload      []byte     `json:"payload,omitempty"`
	LastSyncAt   *time.Time `json:"last_sync_at,omitempty"`
}

type CreatePRRunParams struct {
	ReportID    int64
	PatchFP     string
	Fingerprint *string
	Provider    string
	Repo        string
	BaseBranch  string
	DedupKey    string
	PayloadJSON []byte
}

func (s *Store) CreatePRRun(ctx context.Context, p CreatePRRunParams) (int64, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("missing pool")
	}
	if p.ReportID <= 0 {
		return 0, errors.New("report_id is required")
	}
	if strings.TrimSpace(p.PatchFP) == "" {
		return 0, errors.New("patch_fp is required")
	}
	if strings.TrimSpace(p.Provider) == "" {
		return 0, errors.New("provider is required")
	}
	if strings.TrimSpace(p.Repo) == "" {
		return 0, errors.New("repo is required")
	}
	if strings.TrimSpace(p.BaseBranch) == "" {
		return 0, errors.New("base_branch is required")
	}
	if strings.TrimSpace(p.DedupKey) == "" {
		return 0, errors.New("dedup_key is required")
	}
	var payload any
	if len(p.PayloadJSON) > 0 {
		payload = p.PayloadJSON
	}
	row := s.pool.QueryRow(ctx, `
INSERT INTO `+s.table("as_pr_runs")+` (
  report_id, patch_fp, fingerprint, provider, repo, base_branch, status, dedup_key, payload
) VALUES ($1,$2,$3,$4,$5,$6,'planned',$7,$8)
RETURNING id
`, p.ReportID, strings.TrimSpace(p.PatchFP), nullIfEmptyString(p.Fingerprint), strings.TrimSpace(p.Provider), strings.TrimSpace(p.Repo), strings.TrimSpace(p.BaseBranch), strings.TrimSpace(p.DedupKey), payload)
	var id int64
	if err := row.Scan(&id); err != nil {
		return 0, err
	}
	s.recordWrite("pr_runs.create")
	s.mirrorPRRunCreate(ctx, id, p)
	return id, nil
}

func (s *Store) FindOpenPRRunByDedupKey(ctx context.Context, dedupKey string) (*PRRunRow, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("missing pool")
	}
	key := strings.TrimSpace(dedupKey)
	if key == "" {
		return nil, errors.New("dedup_key is required")
	}
	row := s.pool.QueryRow(ctx, `
SELECT id, created_at, updated_at, report_id, patch_fp, fingerprint, provider, repo, base_branch, head_branch, pr_number, pr_url, status, dedup_key, error_type, error_message, payload, last_sync_at
FROM `+s.table("as_pr_runs")+`
WHERE dedup_key = $1 AND status IN ('planned','draft_open')
ORDER BY created_at DESC
LIMIT 1
`, key)
	return scanPRRunRow(row)
}

func (s *Store) GetPRRun(ctx context.Context, id int64) (*PRRunRow, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("missing pool")
	}
	if id <= 0 {
		return nil, errors.New("id must be > 0")
	}
	row := s.pool.QueryRow(ctx, `
SELECT id, created_at, updated_at, report_id, patch_fp, fingerprint, provider, repo, base_branch, head_branch, pr_number, pr_url, status, dedup_key, error_type, error_message, payload, last_sync_at
FROM `+s.table("as_pr_runs")+`
WHERE id = $1
`, id)
	return scanPRRunRow(row)
}

func (s *Store) ListPRRuns(ctx context.Context, limit int, offset int) ([]PRRunRow, error) {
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
SELECT id, created_at, updated_at, report_id, patch_fp, fingerprint, provider, repo, base_branch, head_branch, pr_number, pr_url, status, dedup_key, error_type, error_message, payload, last_sync_at
FROM `+s.table("as_pr_runs")+`
ORDER BY created_at DESC
LIMIT $1 OFFSET $2
`, lim, off)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]PRRunRow, 0, lim)
	for rows.Next() {
		item, err := scanPRRunRows(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

type UpdatePRRunResultParams struct {
	ID           int64
	Status       string
	HeadBranch   *string
	PRNumber     *int
	PRURL        *string
	PayloadJSON  []byte
	LastSyncAt   *time.Time
	ErrorType    *string
	ErrorMessage *string
}

func (s *Store) UpdatePRRunResult(ctx context.Context, p UpdatePRRunResultParams) error {
	if s == nil || s.pool == nil {
		return errors.New("missing pool")
	}
	if p.ID <= 0 {
		return errors.New("id must be > 0")
	}
	status := strings.TrimSpace(p.Status)
	if status == "" {
		return errors.New("status is required")
	}
	var payload any
	if len(p.PayloadJSON) > 0 {
		payload = p.PayloadJSON
	}
	_, err := s.pool.Exec(ctx, `
UPDATE `+s.table("as_pr_runs")+`
SET updated_at = NOW(),
    status = $2,
    head_branch = $3,
    pr_number = $4,
    pr_url = $5,
    payload = COALESCE($6, payload),
    last_sync_at = $7,
    error_type = $8,
    error_message = $9
WHERE id = $1
`, p.ID, status, nullIfEmptyTrimmed(p.HeadBranch), p.PRNumber, nullIfEmptyTrimmed(p.PRURL), payload, p.LastSyncAt, nullIfEmptyTrimmed(p.ErrorType), nullIfEmptyTrimmed(p.ErrorMessage))
	if err == nil {
		s.recordWrite("pr_runs.update")
		s.mirrorPRRunUpdate(ctx, p)
	}
	return err
}

func scanPRRunRow(row pgx.Row) (*PRRunRow, error) {
	var out PRRunRow
	var payload []byte
	if err := row.Scan(&out.ID, &out.CreatedAt, &out.UpdatedAt, &out.ReportID, &out.PatchFP, &out.Fingerprint, &out.Provider, &out.Repo, &out.BaseBranch, &out.HeadBranch, &out.PRNumber, &out.PRURL, &out.Status, &out.DedupKey, &out.ErrorType, &out.ErrorMessage, &payload, &out.LastSyncAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	out.Payload = payload
	return &out, nil
}

func scanPRRunRows(row pgx.CollectableRow) (PRRunRow, error) {
	var out PRRunRow
	var payload []byte
	err := row.Scan(&out.ID, &out.CreatedAt, &out.UpdatedAt, &out.ReportID, &out.PatchFP, &out.Fingerprint, &out.Provider, &out.Repo, &out.BaseBranch, &out.HeadBranch, &out.PRNumber, &out.PRURL, &out.Status, &out.DedupKey, &out.ErrorType, &out.ErrorMessage, &payload, &out.LastSyncAt)
	out.Payload = payload
	return out, err
}

func nullIfEmptyString(v *string) any {
	if v == nil {
		return nil
	}
	s := strings.TrimSpace(*v)
	if s == "" {
		return nil
	}
	return s
}

func nullIfEmptyTrimmed(v *string) any {
	if v == nil {
		return nil
	}
	s := strings.TrimSpace(*v)
	if s == "" {
		return nil
	}
	return s
}
