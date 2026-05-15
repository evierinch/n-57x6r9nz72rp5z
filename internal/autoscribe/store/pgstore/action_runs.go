package pgstore

import (
	"context"
	"errors"
	"strings"
	"time"
)

type ActionRun struct {
	ID          int64
	RequestedAt time.Time
	ActorRole   *string
	ActorFP     *string
	ActionType  string
	Status      string
	Plan        []byte
}

func (s *Store) CreateActionRun(ctx context.Context, actorRole *string, actorFP *string, actionType string, planJSON []byte) (int64, error) {
	if s == nil || s.pool == nil {
		return 0, errors.New("missing pool")
	}
	at := strings.TrimSpace(actionType)
	if at == "" {
		return 0, errors.New("action_type is required")
	}
	var plan any
	if len(planJSON) > 0 {
		plan = planJSON
	}
	row := s.pool.QueryRow(ctx, `
INSERT INTO `+s.table("as_action_runs")+` (requested_at, actor_role, actor_fp, action_type, status, plan)
VALUES (NOW(), $1, $2, $3, 'planned', $4)
RETURNING id
`, actorRole, actorFP, at, plan)
	var id int64
	if err := row.Scan(&id); err != nil {
		return 0, err
	}
	s.recordWrite("action_runs.create")
	s.mirrorActionRunCreate(ctx, id, actorRole, actorFP, at, planJSON)
	return id, nil
}

func (s *Store) GetActionRun(ctx context.Context, id int64) (*ActionRun, error) {
	if s == nil || s.pool == nil {
		return nil, errors.New("missing pool")
	}
	if id <= 0 {
		return nil, errors.New("id must be > 0")
	}
	row := s.pool.QueryRow(ctx, `
SELECT id, requested_at, actor_role, actor_fp, action_type, status, plan
FROM `+s.table("as_action_runs")+`
WHERE id = $1
`, id)
	var out ActionRun
	var plan []byte
	if err := row.Scan(&out.ID, &out.RequestedAt, &out.ActorRole, &out.ActorFP, &out.ActionType, &out.Status, &plan); err != nil {
		return nil, err
	}
	out.Plan = plan
	return &out, nil
}

type ActionRunUpdate struct {
	Status       string
	OK           *bool
	ErrorType    *string
	ErrorMessage *string
	ResultJSON   []byte
}

func (s *Store) UpdateActionRun(ctx context.Context, id int64, upd ActionRunUpdate) error {
	if s == nil || s.pool == nil {
		return errors.New("missing pool")
	}
	if id <= 0 {
		return errors.New("id must be > 0")
	}
	status := strings.TrimSpace(upd.Status)
	if status == "" {
		status = "updated"
	}
	var result any
	if len(upd.ResultJSON) > 0 {
		result = upd.ResultJSON
	}
	_, err := s.pool.Exec(ctx, `
UPDATE `+s.table("as_action_runs")+`
SET status = $2,
    ok = $3,
    error_type = $4,
    error_message = $5,
    result = $6
WHERE id = $1
`, id, status, upd.OK, upd.ErrorType, upd.ErrorMessage, result)
	if err == nil {
		s.recordWrite("action_runs.update")
		s.mirrorActionRunUpdate(ctx, id, upd)
	}
	return err
}
