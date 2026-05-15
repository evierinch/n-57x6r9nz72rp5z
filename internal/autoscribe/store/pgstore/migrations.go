package pgstore

type migration struct {
	Version int
	UpSQL   string
	DownSQL string
}

// Keep migrations small and strictly ordered.
var migrations = []migration{
	{
		Version: 1,
		UpSQL: `
CREATE TABLE IF NOT EXISTS as_migrations (
  version INT PRIMARY KEY,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS as_check_runs (
  id BIGSERIAL PRIMARY KEY,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  check_type TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'running',
  started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  finished_at TIMESTAMPTZ NULL,
  qualified BOOLEAN NULL,
  summary TEXT NULL,
  meta JSONB NULL
);
CREATE INDEX IF NOT EXISTS idx_as_check_runs_created_at ON as_check_runs(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_as_check_runs_check_type ON as_check_runs(check_type, created_at DESC);

CREATE TABLE IF NOT EXISTS as_observations (
  id BIGSERIAL PRIMARY KEY,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  observed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  severity TEXT NOT NULL DEFAULT 'info',
  source TEXT NOT NULL,
  summary TEXT NOT NULL,
  details JSONB NULL,
  object_type TEXT NULL,
  object_id TEXT NULL,
  tags TEXT[] NULL
);
CREATE INDEX IF NOT EXISTS idx_as_observations_observed_at ON as_observations(observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_as_observations_source ON as_observations(source, observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_as_observations_severity ON as_observations(severity, observed_at DESC);

CREATE TABLE IF NOT EXISTS as_reports (
  id BIGSERIAL PRIMARY KEY,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  check_run_id BIGINT NULL REFERENCES as_check_runs(id) ON DELETE SET NULL,
  title TEXT NOT NULL,
  body_markdown TEXT NULL,
  payload JSONB NULL
);
CREATE INDEX IF NOT EXISTS idx_as_reports_created_at ON as_reports(created_at DESC);

CREATE TABLE IF NOT EXISTS as_action_runs (
  id BIGSERIAL PRIMARY KEY,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  requested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  actor_role TEXT NULL,
  actor_fp TEXT NULL,
  action_type TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'planned',
  ok BOOLEAN NULL,
  error_type TEXT NULL,
  error_message TEXT NULL,
  plan JSONB NULL,
  result JSONB NULL
);
CREATE INDEX IF NOT EXISTS idx_as_action_runs_created_at ON as_action_runs(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_as_action_runs_action_type ON as_action_runs(action_type, created_at DESC);
`,
		DownSQL: `
DROP TABLE IF EXISTS as_action_runs;
DROP TABLE IF EXISTS as_reports;
DROP TABLE IF EXISTS as_observations;
DROP TABLE IF EXISTS as_check_runs;
DROP TABLE IF EXISTS as_migrations;
`,
	},
	{
		Version: 2,
		UpSQL: `
-- Query/aggregation indexes (idempotent).
CREATE INDEX IF NOT EXISTS idx_as_observations_object ON as_observations(object_type, object_id, observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_as_observations_tags_gin ON as_observations USING GIN(tags);
CREATE INDEX IF NOT EXISTS idx_as_observations_error_type ON as_observations ((details->>'error_type'), observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_as_observations_trace_id ON as_observations ((details->>'trace_id'), observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_as_observations_request_id ON as_observations ((details->>'request_id'), observed_at DESC);
`,
		DownSQL: `
DROP INDEX IF EXISTS idx_as_observations_request_id;
DROP INDEX IF EXISTS idx_as_observations_trace_id;
DROP INDEX IF EXISTS idx_as_observations_error_type;
DROP INDEX IF EXISTS idx_as_observations_tags_gin;
DROP INDEX IF EXISTS idx_as_observations_object;
`,
	},
	{
		Version: 3,
		UpSQL: `
CREATE TABLE IF NOT EXISTS as_pr_runs (
  id BIGSERIAL PRIMARY KEY,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  report_id BIGINT NOT NULL REFERENCES as_reports(id) ON DELETE CASCADE,
  patch_fp TEXT NOT NULL,
  fingerprint TEXT NULL,
  provider TEXT NOT NULL,
  repo TEXT NOT NULL,
  base_branch TEXT NOT NULL,
  head_branch TEXT NULL,
  pr_number INT NULL,
  pr_url TEXT NULL,
  status TEXT NOT NULL DEFAULT 'planned',
  dedup_key TEXT NOT NULL,
  error_type TEXT NULL,
  error_message TEXT NULL,
  payload JSONB NULL,
  last_sync_at TIMESTAMPTZ NULL
);
CREATE INDEX IF NOT EXISTS idx_as_pr_runs_created_at ON as_pr_runs(created_at DESC);
CREATE INDEX IF NOT EXISTS idx_as_pr_runs_status ON as_pr_runs(status, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_as_pr_runs_report_id ON as_pr_runs(report_id, created_at DESC);
CREATE UNIQUE INDEX IF NOT EXISTS idx_as_pr_runs_open_dedup ON as_pr_runs(dedup_key) WHERE status IN ('planned','draft_open');
`,
		DownSQL: `
DROP INDEX IF EXISTS idx_as_pr_runs_open_dedup;
DROP INDEX IF EXISTS idx_as_pr_runs_report_id;
DROP INDEX IF EXISTS idx_as_pr_runs_status;
DROP INDEX IF EXISTS idx_as_pr_runs_created_at;
DROP TABLE IF EXISTS as_pr_runs;
`,
	},
}
