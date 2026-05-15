package service

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	neturl "net/url"
	"os"
	"os/exec"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/actions"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/audit"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/authz"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/collector"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/probe"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/queue"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/kafkafront"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/mysqlshadow"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/pgstore"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/synthetic"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/instanceid"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/publicerror"
	platredis "github.com/evierinch/ccg-auto-scribe/internal/platform/redis"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/version"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
	"log/slog"
)

type ToolStatus struct {
	OK      bool   `json:"ok"`
	Found   bool   `json:"found"`
	Version string `json:"version,omitempty"`
	Error   string `json:"error,omitempty"`
}

type DoctorStatus struct {
	Node  ToolStatus `json:"node"`
	Codex ToolStatus `json:"codex"`
}

type HealthStatus struct {
	OK         bool           `json:"ok"`
	Now        string         `json:"now"`
	InstanceID string         `json:"instance_id"`
	Version    map[string]any `json:"version"`

	Doctor    DoctorStatus   `json:"doctor"`
	Providers []probe.Status `json:"providers"`

	Scheduler map[string]any `json:"scheduler"`
	Queue     map[string]any `json:"queue"`
	Store     map[string]any `json:"store"`
	Sidecars  map[string]any `json:"sidecars"`
}

type Deps struct {
	Logger *slog.Logger
	Store  *pgstore.Store

	RedisClient              *goredis.Client
	Queue                    *queue.RedisQueue
	MySQLShadow              mysqlObservationShadow
	KafkaMirror              kafkaObservationMirror
	QueueStartErrorType      string
	MySQLShadowInitErrorType string
	KafkaMirrorInitErrorType string
}

type mysqlObservationShadow interface {
	pgstore.ObservationMirror
	Snapshot() mysqlshadow.Snapshot
	ListObservationShadows(ctx context.Context, q pgstore.ObservationListQuery) ([]pgstore.ObservationRow, error)
	LatestReportShadow(ctx context.Context) (*pgstore.ReportRow, error)
	ListReportShadows(ctx context.Context, limit int, offset int) ([]pgstore.ReportRow, error)
	GetReportShadow(ctx context.Context, id int64) (*pgstore.ReportRow, error)
	SearchCallShadows(ctx context.Context, q pgstore.CallSearchQuery) ([]pgstore.ObservationRow, error)
	TopErrorsShadow(ctx context.Context, q pgstore.TopErrorsQuery) (pgstore.TopErrorsResult, error)
}

type kafkaObservationMirror interface {
	pgstore.ObservationMirror
	Snapshot() kafkafront.Snapshot
	EnqueueObservation(ctx context.Context, o pgstore.Observation) error
	ReadObservation(ctx context.Context) (*kafkafront.ObservationEnvelope, bool, error)
	CommitObservation(ctx context.Context, env *kafkafront.ObservationEnvelope) error
}

type Service struct {
	logger *slog.Logger

	startedAt time.Time

	audit   *audit.Log
	probes  *probe.Manager
	actions *actions.Executor

	store                      *pgstore.Store
	redis                      *goredis.Client
	queue                      *queue.RedisQueue
	mysqlShadow                mysqlObservationShadow
	kafkaMirror                kafkaObservationMirror
	queueStartErrorType        string
	mysqlShadowInitErrorType   string
	kafkaMirrorInitErrorType   string
	mysqlReadFallbackHits      int64
	mysqlReadFallbackFails     int64
	mysqlBackfillRuns          int64
	mysqlBackfillObs           int64
	mysqlBackfillReports       int64
	mysqlBackfillLastAt        time.Time
	mysqlBackfillLastErrorType string

	mu           sync.RWMutex
	lastDoctor   DoctorStatus
	lastDoctorAt time.Time

	lastSidecarProbe   sidecarProbeStatus
	lastSidecarProbeAt time.Time

	storePeakTotalConns    int32
	storePeakAcquiredConns int32
	storePeakUpdatedAt     time.Time

	storeDegraded          bool
	storeDegradedUpdatedAt time.Time
	storeBudgetLastAlertAt time.Time

	collectors      *collector.Registry
	collectorRunner *collector.Runner
	lastCollectAt   time.Time
	lastCollect     []collector.Result

	lastEnqueueAt        time.Time
	lastEnqueueOK        bool
	lastEnqueueErrorType string
	totalEnqueueAttempts int64
	totalEnqueueAccepted int64
	totalEnqueueDeduped  int64
	totalEnqueueFailed   int64

	lastIngestAt         time.Time
	lastIngestProcessed  int
	lastIngestFailed     int
	lastIngestErrorType  string
	totalIngestProcessed int64
	totalIngestFailed    int64

	workspaceCleanupLastAt        time.Time
	workspaceCleanupLastDeleted   int
	workspaceCleanupLastErrorType string
	workspaceDegraded             bool
	workspaceDegradedUpdatedAt    time.Time

	lastMaintenanceAt        time.Time
	lastMaintenanceQualified *bool
	lastMaintenanceReportID  int64
	lastMaintenanceMode      string

	selfPingURL      string
	selfPingInterval time.Duration
	lastSelfPingAt   time.Time
	lastSelfPingErr  string
}

type tcpProbeStatus struct {
	Configured     bool
	OK             bool
	CheckedAt      time.Time
	ErrorType      string
	TargetRedact   bool
	TotalCount     int
	ReachableCount int
}

type sidecarProbeStatus struct {
	MySQL tcpProbeStatus
	Kafka tcpProbeStatus
}

type observationCtxKey string

const skipKafkaMirrorKey observationCtxKey = "skipKafkaMirror"

func withSkipKafkaMirror(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, skipKafkaMirrorKey, true)
}

func shouldSkipKafkaMirror(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	v, _ := ctx.Value(skipKafkaMirrorKey).(bool)
	return v
}

func isNilMySQLShadow(sh mysqlObservationShadow) bool {
	if sh == nil {
		return true
	}
	v := reflect.ValueOf(sh)
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice, reflect.Func:
		return v.IsNil()
	default:
		return false
	}
}

func isNilKafkaMirror(sh kafkaObservationMirror) bool {
	if sh == nil {
		return true
	}
	v := reflect.ValueOf(sh)
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice, reflect.Func:
		return v.IsNil()
	default:
		return false
	}
}

type multiObservationMirror struct {
	mysql mysqlObservationShadow
	kafka kafkaObservationMirror
}

func (m multiObservationMirror) MirrorObservation(ctx context.Context, o pgstore.Observation) error {
	if m.mysql != nil {
		_ = m.mysql.MirrorObservation(ctx, o)
	}
	if m.kafka != nil && !shouldSkipKafkaMirror(ctx) {
		_ = m.kafka.MirrorObservation(ctx, o)
	}
	return nil
}
func (m multiObservationMirror) MirrorReport(ctx context.Context, reportID int64, checkRunID *int64, title string, bodyMarkdown *string, payloadJSON []byte) error {
	if m.mysql != nil {
		_ = m.mysql.MirrorReport(ctx, reportID, checkRunID, title, bodyMarkdown, payloadJSON)
	}
	if m.kafka != nil && !shouldSkipKafkaMirror(ctx) {
		_ = m.kafka.MirrorReport(ctx, reportID, checkRunID, title, bodyMarkdown, payloadJSON)
	}
	return nil
}
func (m multiObservationMirror) MirrorCheckRunStart(ctx context.Context, cr pgstore.CheckRun, metaJSON []byte) error {
	if m.mysql != nil {
		_ = m.mysql.MirrorCheckRunStart(ctx, cr, metaJSON)
	}
	if m.kafka != nil && !shouldSkipKafkaMirror(ctx) {
		_ = m.kafka.MirrorCheckRunStart(ctx, cr, metaJSON)
	}
	return nil
}
func (m multiObservationMirror) MirrorCheckRunFinish(ctx context.Context, id int64, qualified *bool, status string, summary *string) error {
	if m.mysql != nil {
		_ = m.mysql.MirrorCheckRunFinish(ctx, id, qualified, status, summary)
	}
	if m.kafka != nil && !shouldSkipKafkaMirror(ctx) {
		_ = m.kafka.MirrorCheckRunFinish(ctx, id, qualified, status, summary)
	}
	return nil
}
func (m multiObservationMirror) MirrorActionRunCreate(ctx context.Context, id int64, actorRole *string, actorFP *string, actionType string, planJSON []byte) error {
	if m.mysql != nil {
		_ = m.mysql.MirrorActionRunCreate(ctx, id, actorRole, actorFP, actionType, planJSON)
	}
	if m.kafka != nil && !shouldSkipKafkaMirror(ctx) {
		_ = m.kafka.MirrorActionRunCreate(ctx, id, actorRole, actorFP, actionType, planJSON)
	}
	return nil
}
func (m multiObservationMirror) MirrorActionRunUpdate(ctx context.Context, id int64, upd pgstore.ActionRunUpdate) error {
	if m.mysql != nil {
		_ = m.mysql.MirrorActionRunUpdate(ctx, id, upd)
	}
	if m.kafka != nil && !shouldSkipKafkaMirror(ctx) {
		_ = m.kafka.MirrorActionRunUpdate(ctx, id, upd)
	}
	return nil
}
func (m multiObservationMirror) MirrorPRRunCreate(ctx context.Context, id int64, p pgstore.CreatePRRunParams) error {
	if m.mysql != nil {
		_ = m.mysql.MirrorPRRunCreate(ctx, id, p)
	}
	if m.kafka != nil && !shouldSkipKafkaMirror(ctx) {
		_ = m.kafka.MirrorPRRunCreate(ctx, id, p)
	}
	return nil
}
func (m multiObservationMirror) MirrorPRRunUpdate(ctx context.Context, p pgstore.UpdatePRRunResultParams) error {
	if m.mysql != nil {
		_ = m.mysql.MirrorPRRunUpdate(ctx, p)
	}
	if m.kafka != nil && !shouldSkipKafkaMirror(ctx) {
		_ = m.kafka.MirrorPRRunUpdate(ctx, p)
	}
	return nil
}

func New(deps Deps) *Service {
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}

	reg := collector.NewRegistry()
	var pool *pgxpool.Pool
	if deps.Store != nil {
		pool = deps.Store.Pool()
	}
	_ = reg.Register(collector.NewPostgresCollector(pool))
	_ = reg.Register(collector.NewValkeyCollector(deps.RedisClient))
	_ = reg.Register(collector.NewQueueBacklogCollector(deps.RedisClient))
	_ = reg.Register(collector.NewHTTPCollectorFromEnv())
	_ = reg.Register(collector.NewResourceCollector())
	_ = reg.Register(collector.NewOAuthPoolCollector())
	_ = reg.Register(collector.NewNeonPoolCollector())
	_ = reg.Register(collector.NewCredentialKillCollector(pool))

	timeoutSec := envIntClamp("AUTO_SCRIBE_COLLECTOR_TIMEOUT_SECONDS", 5, 1, 60)
	maxC := envIntClamp("AUTO_SCRIBE_COLLECTOR_MAX_CONCURRENCY", 4, 1, 32)
	runner := collector.NewRunner(collector.Config{
		Timeout:        time.Duration(timeoutSec) * time.Second,
		MaxConcurrency: maxC,
	})

	mysqlShadow := deps.MySQLShadow
	if isNilMySQLShadow(mysqlShadow) {
		mysqlShadow = nil
	}
	kafkaMirror := deps.KafkaMirror
	if isNilKafkaMirror(kafkaMirror) {
		kafkaMirror = nil
	}
	if deps.Store != nil {
		switch {
		case mysqlShadow != nil && kafkaMirror != nil:
			deps.Store.SetObservationMirror(multiObservationMirror{mysql: mysqlShadow, kafka: kafkaMirror})
		case mysqlShadow != nil:
			deps.Store.SetObservationMirror(mysqlShadow)
		case kafkaMirror != nil:
			deps.Store.SetObservationMirror(kafkaMirror)
		}
		if kafkaMirror != nil && kafkaMirror.Snapshot().Mode == "front_prefer" {
			deps.Store.SetObservationFront(kafkaMirror)
		}
	}

	return &Service{
		logger:                   logger,
		startedAt:                time.Now().UTC(),
		audit:                    audit.New(2000),
		probes:                   probe.New(probe.FromEnv(), 5*time.Minute),
		actions:                  actions.NewExecutor(logger, deps.Store),
		store:                    deps.Store,
		redis:                    deps.RedisClient,
		queue:                    deps.Queue,
		mysqlShadow:              mysqlShadow,
		kafkaMirror:              kafkaMirror,
		queueStartErrorType:      strings.TrimSpace(deps.QueueStartErrorType),
		mysqlShadowInitErrorType: strings.TrimSpace(deps.MySQLShadowInitErrorType),
		kafkaMirrorInitErrorType: strings.TrimSpace(deps.KafkaMirrorInitErrorType),
		collectors:               reg,
		collectorRunner:          runner,
		selfPingURL:              strings.TrimSpace(os.Getenv("AUTO_SCRIBE_SELF_PING_URL")),
		selfPingInterval:         time.Duration(envIntClamp("AUTO_SCRIBE_SELF_PING_INTERVAL_SECONDS", 780, 60, 3600)) * time.Second,
	}
}

func (s *Service) Start(ctx context.Context) {
	if s == nil {
		return
	}
	if s.probes != nil {
		s.probes.Start(ctx)
	}
	go s.doctorLoop(ctx)
	go s.cleanupLoop(ctx)
	go s.workspaceCleanupLoop(ctx)
	go s.heartbeatLoop(ctx)
	go s.collectorLoop(ctx)
	go s.ingestLoop(ctx)
	go s.kafkaObservationFrontLoop(ctx)
	go s.maintenanceLoop(ctx)
	go s.mysqlShadowBackfillLoop(ctx)
	if s.selfPingURL != "" {
		go s.selfPingLoop(ctx)
	}
}

func (s *Service) Audit() *audit.Log {
	if s == nil {
		return nil
	}
	return s.audit
}

func (s *Service) ActionsModeStatus() actions.ModeStatus {
	if s == nil || s.actions == nil {
		return actions.ModeStatus{Effective: actions.ModeDisabled, Source: "missing", Env: actions.ModeFromEnv()}
	}
	return s.actions.ModeStatus()
}

func (s *Service) ActionsSetMode(ctx context.Context, actor authz.Actor, raw string) (actions.ModeStatus, error) {
	if s == nil || s.actions == nil {
		return actions.ModeStatus{}, errors.New("actions_not_configured")
	}
	before := s.actions.ModeStatus()
	mode := actions.ParseMode(raw)
	if err := s.actions.SetOverrideMode(actor, mode); err != nil {
		if s.audit != nil {
			s.audit.Add(actor, "actions.mode:set", false, "forbidden", "", map[string]any{"mode": string(mode)})
		}
		return before, err
	}
	after := s.actions.ModeStatus()

	if s.audit != nil {
		s.audit.Add(actor, "actions.mode:set", true, "", "", map[string]any{
			"from": string(before.Effective),
			"to":   string(after.Effective),
		})
	}
	if s.store != nil {
		details, _ := json.Marshal(map[string]any{
			"from":              string(before.Effective),
			"to":                string(after.Effective),
			"source":            after.Source,
			"actor_role":        actor.Role.String(),
			"actor_fp":          actor.TokenFP,
			"credential_redact": true,
		})
		_ = s.store.InsertObservation(ctx, pgstore.Observation{
			ObservedAt: time.Now().UTC(),
			Severity:   "info",
			Source:     "actions/mode",
			Summary:    "actions mode changed",
			Details:    details,
			Tags:       []string{"audit"},
		})
	}
	return after, nil
}

func (s *Service) ActionsDryRun(ctx context.Context, actor authz.Actor, req actions.Request) (actions.DryRunResult, error) {
	if s == nil || s.actions == nil {
		return actions.DryRunResult{}, errors.New("actions_not_configured")
	}
	return s.actions.DryRun(ctx, actor, actions.IntentManual, req)
}

func (s *Service) ActionsPlan(ctx context.Context, actor authz.Actor, req actions.Request) (int64, actions.DryRunResult, error) {
	if s == nil || s.actions == nil {
		return 0, actions.DryRunResult{}, errors.New("actions_not_configured")
	}
	return s.actions.PlanAction(ctx, actor, req)
}

func (s *Service) ActionsExecute(ctx context.Context, actor authz.Actor, id int64) (actions.ExecuteResult, error) {
	if s == nil || s.actions == nil {
		return actions.ExecuteResult{}, errors.New("actions_not_configured")
	}
	return s.actions.ExecuteActionRun(ctx, actor, id)
}

func (s *Service) SearchCalls(ctx context.Context, q pgstore.CallSearchQuery) ([]pgstore.ObservationRow, error) {
	if s == nil {
		return nil, errors.New("store_not_configured")
	}
	if s.mysqlReadPrimaryEnabled() {
		items, err := s.mysqlShadow.SearchCallShadows(ctx, q)
		if err == nil && (len(items) > 0 || s.store == nil) {
			return items, nil
		}
		if s.store != nil {
			return s.store.SearchCalls(ctx, q)
		}
		return items, err
	}
	if s.store != nil {
		items, err := s.store.SearchCalls(ctx, q)
		if err == nil {
			return items, nil
		}
		if s.mysqlShadow == nil {
			return nil, err
		}
	}
	if s.mysqlShadow != nil {
		items, err := s.mysqlShadow.SearchCallShadows(ctx, q)
		s.noteMySQLReadFallback(err == nil)
		return items, err
	}
	return nil, errors.New("store_not_configured")
}

func (s *Service) TopErrors(ctx context.Context, q pgstore.TopErrorsQuery) (pgstore.TopErrorsResult, error) {
	if s == nil {
		return pgstore.TopErrorsResult{}, errors.New("store_not_configured")
	}
	if s.mysqlReadPrimaryEnabled() {
		out, err := s.mysqlShadow.TopErrorsShadow(ctx, q)
		if err == nil && (len(out.Groups) > 0 || len(out.DependencyAlerts) > 0 || out.TraceSupport || s.store == nil) {
			return out, nil
		}
		if s.store != nil {
			return s.store.TopErrors(ctx, q)
		}
		return out, err
	}
	if s.store != nil {
		out, err := s.store.TopErrors(ctx, q)
		if err == nil {
			return out, nil
		}
		if s.mysqlShadow == nil {
			return pgstore.TopErrorsResult{}, err
		}
	}
	if s.mysqlShadow != nil {
		out, err := s.mysqlShadow.TopErrorsShadow(ctx, q)
		s.noteMySQLReadFallback(err == nil)
		return out, err
	}
	return pgstore.TopErrorsResult{}, errors.New("store_not_configured")
}

func (s *Service) ListActionRuns(ctx context.Context, since time.Time, until time.Time, limit int) ([]pgstore.ActionRunRow, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("store_not_configured")
	}
	return s.store.ListActionRuns(ctx, since, until, limit)
}

func (s *Service) CredentialsOverview(ctx context.Context) (map[string]any, error) {
	if s == nil || s.store == nil {
		return nil, errors.New("store_not_configured")
	}
	oauthObs, err := s.store.LatestObservationBySource(ctx, "credentials/oauth_overview")
	if err != nil {
		return nil, err
	}
	protectObs, err := s.store.LatestObservationBySource(ctx, "credentials/protection_mode")
	if err != nil {
		return nil, err
	}
	confirmObs, err := s.store.LatestObservationBySource(ctx, "credentials/oauth_manual_confirm")
	if err != nil {
		return nil, err
	}

	var oauth any = map[string]any{"configured": false}
	if oauthObs != nil && len(oauthObs.Details) > 0 {
		var m map[string]any
		if json.Unmarshal(oauthObs.Details, &m) == nil && len(m) > 0 {
			oauth = m
		}
	}

	var protect any = map[string]any{"active": false}
	if protectObs != nil && len(protectObs.Details) > 0 {
		var m map[string]any
		if json.Unmarshal(protectObs.Details, &m) == nil && len(m) > 0 {
			protect = m
		}
	}

	lastCheckedAt := (*string)(nil)
	if oauthObs != nil && !oauthObs.ObservedAt.IsZero() {
		v := oauthObs.ObservedAt.UTC().Format(time.RFC3339)
		lastCheckedAt = &v
	}
	lastConfirmAt := (*string)(nil)
	if confirmObs != nil && !confirmObs.ObservedAt.IsZero() {
		v := confirmObs.ObservedAt.UTC().Format(time.RFC3339)
		lastConfirmAt = &v
	}

	return map[string]any{
		"oauth": map[string]any{
			"last_checked_at":        lastCheckedAt,
			"overview":               oauth,
			"protection_mode":        protect,
			"last_manual_confirm_at": lastConfirmAt,
		},
	}, nil
}

func (s *Service) CredentialsOAuthConfirm(ctx context.Context, actor authz.Actor) error {
	if s == nil || s.store == nil {
		return errors.New("store_not_configured")
	}
	if actor.Role < authz.RoleOps {
		return errors.New("forbidden")
	}
	details, _ := json.Marshal(map[string]any{
		"actor_role":        actor.Role.String(),
		"actor_fp":          actor.TokenFP,
		"credential_redact": true,
	})
	return s.store.InsertObservation(ctx, pgstore.Observation{
		ObservedAt: time.Now().UTC(),
		Severity:   "info",
		Source:     "credentials/oauth_manual_confirm",
		Summary:    "oauth manual confirmation",
		Details:    details,
		Tags:       []string{"audit"},
	})
}

func (s *Service) ListObservations(ctx context.Context, q pgstore.ObservationListQuery) ([]pgstore.ObservationRow, error) {
	if s == nil {
		return nil, errors.New("store_not_configured")
	}
	if s.mysqlReadPrimaryEnabled() {
		items, err := s.mysqlShadow.ListObservationShadows(ctx, q)
		if err == nil && (len(items) > 0 || s.store == nil) {
			return items, nil
		}
		if s.store != nil {
			return s.store.ListObservations(ctx, q)
		}
		return items, err
	}
	if s.store != nil {
		items, err := s.store.ListObservations(ctx, q)
		if err == nil {
			return items, nil
		}
		if s.mysqlShadow == nil {
			return nil, err
		}
	}
	if s.mysqlShadow != nil {
		items, err := s.mysqlShadow.ListObservationShadows(ctx, q)
		s.noteMySQLReadFallback(err == nil)
		return items, err
	}
	return nil, errors.New("store_not_configured")
}

func (s *Service) LatestReport(ctx context.Context) (*pgstore.ReportRow, error) {
	if s == nil {
		return nil, errors.New("store_not_configured")
	}
	if s.mysqlReadPrimaryEnabled() {
		item, err := s.mysqlShadow.LatestReportShadow(ctx)
		if err == nil && (item != nil || s.store == nil) {
			return item, nil
		}
		if s.store != nil {
			return s.store.LatestReport(ctx)
		}
		return item, err
	}
	if s.store != nil {
		item, err := s.store.LatestReport(ctx)
		if err == nil {
			return item, nil
		}
		if s.mysqlShadow == nil {
			return nil, err
		}
	}
	if s.mysqlShadow != nil {
		item, err := s.mysqlShadow.LatestReportShadow(ctx)
		s.noteMySQLReadFallback(err == nil)
		return item, err
	}
	return nil, errors.New("store_not_configured")
}

func (s *Service) ListReports(ctx context.Context, limit int, offset int) ([]pgstore.ReportRow, error) {
	if s == nil {
		return nil, errors.New("store_not_configured")
	}
	if s.mysqlReadPrimaryEnabled() {
		items, err := s.mysqlShadow.ListReportShadows(ctx, limit, offset)
		if err == nil && (len(items) > 0 || s.store == nil) {
			return items, nil
		}
		if s.store != nil {
			return s.store.ListReports(ctx, limit, offset)
		}
		return items, err
	}
	if s.store != nil {
		items, err := s.store.ListReports(ctx, limit, offset)
		if err == nil {
			return items, nil
		}
		if s.mysqlShadow == nil {
			return nil, err
		}
	}
	if s.mysqlShadow != nil {
		items, err := s.mysqlShadow.ListReportShadows(ctx, limit, offset)
		s.noteMySQLReadFallback(err == nil)
		return items, err
	}
	return nil, errors.New("store_not_configured")
}

func (s *Service) GetReport(ctx context.Context, id int64) (*pgstore.ReportRow, error) {
	if s == nil {
		return nil, errors.New("store_not_configured")
	}
	if s.mysqlReadPrimaryEnabled() {
		item, err := s.mysqlShadow.GetReportShadow(ctx, id)
		if err == nil && (item != nil || s.store == nil) {
			return item, nil
		}
		if s.store != nil {
			return s.store.GetReport(ctx, id)
		}
		return item, err
	}
	if s.store != nil {
		item, err := s.store.GetReport(ctx, id)
		if err == nil {
			return item, nil
		}
		if s.mysqlShadow == nil {
			return nil, err
		}
	}
	if s.mysqlShadow != nil {
		item, err := s.mysqlShadow.GetReportShadow(ctx, id)
		s.noteMySQLReadFallback(err == nil)
		return item, err
	}
	return nil, errors.New("store_not_configured")
}

type EvidenceBundle struct {
	GeneratedAt string `json:"generated_at"`
	Since       string `json:"since"`
	Until       string `json:"until"`

	Health      HealthStatus            `json:"health"`
	Credentials map[string]any          `json:"credentials,omitempty"`
	TopErrors   pgstore.TopErrorsResult `json:"top_errors"`

	Observations []pgstore.ObservationRow `json:"observations"`
	ActionRuns   []pgstore.ActionRunRow   `json:"action_runs,omitempty"`
	LatestReport *pgstore.ReportRow       `json:"latest_report,omitempty"`
	Reports      []pgstore.ReportRow      `json:"reports,omitempty"`
}

func (s *Service) ExportEvidenceBundle(ctx context.Context, since time.Time, until time.Time, limitObservations int) (EvidenceBundle, error) {
	if s == nil || s.store == nil {
		return EvidenceBundle{}, errors.New("store_not_configured")
	}
	if since.IsZero() || until.IsZero() || !until.After(since) {
		now := time.Now().UTC()
		until = now.Add(5 * time.Second)
		since = now.Add(-1 * time.Hour)
	}
	lim := limitObservations
	if lim <= 0 {
		lim = 500
	}
	if lim > 5000 {
		lim = 5000
	}

	obs, err := s.store.ListObservations(ctx, pgstore.ObservationListQuery{
		Since:  since,
		Until:  until,
		Limit:  lim,
		Offset: 0,
	})
	if err != nil {
		return EvidenceBundle{}, err
	}
	acts, _ := s.store.ListActionRuns(ctx, since, until, 200)
	latest, _ := s.store.LatestReport(ctx)
	history, _ := s.store.ListReports(ctx, 50, 0)
	cred, _ := s.CredentialsOverview(ctx)
	top, _ := s.store.TopErrors(ctx, pgstore.TopErrorsQuery{Since: since, Until: until, Limit: 20})

	return EvidenceBundle{
		GeneratedAt:  time.Now().UTC().Format(time.RFC3339),
		Since:        since.UTC().Format(time.RFC3339),
		Until:        until.UTC().Format(time.RFC3339),
		Health:       s.Health(ctx),
		Credentials:  cred,
		TopErrors:    top,
		Observations: obs,
		ActionRuns:   acts,
		LatestReport: latest,
		Reports:      history,
	}, nil
}

func (s *Service) UpstreamPGRotationStatus(ctx context.Context) (map[string]any, error) {
	base := strings.TrimRight(strings.TrimSpace(os.Getenv("AUTO_SCRIBE_UPSTREAM_OPS_BASE_URL")), "/")
	key := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_UPSTREAM_ADMIN_KEY"))
	if base == "" || key == "" {
		return map[string]any{"configured": false}, nil
	}
	timeoutMS := envIntClamp("AUTO_SCRIBE_UPSTREAM_TIMEOUT_MS", 4000, 250, 60000)
	c := &http.Client{Timeout: time.Duration(timeoutMS) * time.Millisecond}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/ops/pg-rotation/status", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+key)
	req.Header.Set("Accept", "application/json")

	res, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return map[string]any{
			"configured":    true,
			"ok":            false,
			"error_type":    "upstream_http_" + strconv.Itoa(res.StatusCode),
			"target_redact": true,
		}, nil
	}

	var raw map[string]any
	if err := json.NewDecoder(res.Body).Decode(&raw); err != nil {
		return map[string]any{
			"configured":    true,
			"ok":            false,
			"error_type":    "upstream_decode_failed",
			"target_redact": true,
		}, nil
	}
	return map[string]any{
		"configured": true,
		"status":     redactUpstreamPGRotationStatus(raw),
	}, nil
}

func redactUpstreamPGRotationStatus(resp map[string]any) map[string]any {
	out := map[string]any{}
	if v, ok := resp["ok"]; ok {
		out["ok"] = v
	}
	if v, ok := resp["now"]; ok {
		out["now"] = v
	}
	if v, ok := resp["connected_mismatch"]; ok {
		out["connected_mismatch"] = v
	}
	if pg, ok := resp["pg"].(map[string]any); ok {
		out["pg"] = keepKeys(pg, []string{"pg_slot", "pg_schedule_slot", "pg_force_active", "pg_force_slot", "pg_force_until", "pg_switch_count_1h"})
	}
	out["target_redact"] = true
	return out
}

func keepKeys(m map[string]any, keys []string) map[string]any {
	out := map[string]any{}
	for _, k := range keys {
		if v, ok := m[k]; ok {
			out[k] = v
		}
	}
	return out
}

func (s *Service) Health(ctx context.Context) HealthStatus {
	now := time.Now().UTC().Format(time.RFC3339)

	// Capture local queue health before optional doctor/sidecar probes. Those
	// probes may spend part of the caller deadline on tool/version checks or TCP
	// dials; queue backlog should still remain visible in the returned health
	// snapshot.
	queueStatus := map[string]any{"configured": false}
	if s.queue == nil && strings.TrimSpace(s.queueStartErrorType) != "" {
		queueStatus["start_error_type"] = strings.TrimSpace(s.queueStartErrorType)
	}
	if s.queue != nil && s.redis != nil {
		queueStatus["configured"] = true
		if backlog, err := s.redis.LLen(ctx, "as:queue").Result(); err == nil {
			queueStatus["backlog"] = backlog
		}
		if ps := s.redis.PoolStats(); ps != nil {
			queueStatus["pool_hits"] = ps.Hits
			queueStatus["pool_misses"] = ps.Misses
			queueStatus["pool_timeouts"] = ps.Timeouts
			queueStatus["pool_total_conns"] = ps.TotalConns
			queueStatus["pool_idle_conns"] = ps.IdleConns
			queueStatus["pool_stale_conns"] = ps.StaleConns
		}
	}

	doc := s.getDoctorCached(ctx)
	providers := []probe.Status{}
	if s.probes != nil {
		providers = s.probes.List()
	}

	store := map[string]any{
		"configured":                              false,
		"write_observations_kafka_front":          int64(0),
		"write_observations_kafka_front_fallback": int64(0),
		"write_last_kind":                         "",
		"write_last_at":                           "",
		"write_observations_insert":               int64(0),
		"write_reports_insert":                    int64(0),
		"write_check_runs_start":                  int64(0),
		"write_check_runs_finish":                 int64(0),
		"write_action_runs_create":                int64(0),
		"write_action_runs_update":                int64(0),
		"write_pr_runs_create":                    int64(0),
		"write_pr_runs_update":                    int64(0),
		"write_cleanup_run":                       int64(0),
		"write_surface_visible":                   true,
		"write_kafka_front_candidate":             "observations.insert",
		"write_mysql_candidate":                   "none",
		"read_mysql_candidate":                    "none",
	}
	if s.store != nil {
		stats := s.store.WriteStats()
		store["write_last_kind"] = strings.TrimSpace(stats.LastWriteKind)
		store["write_last_at"] = formatOptionalTime(stats.LastWriteAt)
		store["write_observations_kafka_front"] = stats.Counts["observations.kafka_front"]
		store["write_observations_kafka_front_fallback"] = stats.Counts["observations.kafka_front_fallback"]
		store["write_observations_insert"] = stats.Counts["observations.insert"]
		store["write_reports_insert"] = stats.Counts["reports.insert"]
		store["write_check_runs_start"] = stats.Counts["check_runs.start"]
		store["write_check_runs_finish"] = stats.Counts["check_runs.finish"]
		store["write_action_runs_create"] = stats.Counts["action_runs.create"]
		store["write_action_runs_update"] = stats.Counts["action_runs.update"]
		store["write_pr_runs_create"] = stats.Counts["pr_runs.create"]
		store["write_pr_runs_update"] = stats.Counts["pr_runs.update"]
		store["write_cleanup_run"] = stats.Counts["cleanup.run"]
	}
	if s.store != nil && s.store.Pool() != nil {
		st := s.store.Pool().Stat()
		store["configured"] = true
		store["max_conns"] = st.MaxConns()
		store["total_conns"] = st.TotalConns()
		store["acquired_conns"] = st.AcquiredConns()
		store["idle_conns"] = st.IdleConns()

		pct := envIntClamp("AUTO_SCRIBE_STORE_ACQUIRED_CONN_DEGRADE_PCT", 80, 10, 100)
		threshold := int32(0)
		if st.MaxConns() > 0 {
			threshold = st.MaxConns() * int32(pct) / 100
			if threshold < 1 {
				threshold = 1
			}
			if threshold > st.MaxConns() {
				threshold = st.MaxConns()
			}
		} else {
			threshold = int32(envIntClamp("AUTO_SCRIBE_STORE_ACQUIRED_CONN_DEGRADE_ABS", 8, 1, 1000))
		}

		s.mu.Lock()
		if st.TotalConns() > s.storePeakTotalConns {
			s.storePeakTotalConns = st.TotalConns()
			s.storePeakUpdatedAt = time.Now().UTC()
		}
		if st.AcquiredConns() > s.storePeakAcquiredConns {
			s.storePeakAcquiredConns = st.AcquiredConns()
			s.storePeakUpdatedAt = time.Now().UTC()
		}
		peakTotal := s.storePeakTotalConns
		peakAcq := s.storePeakAcquiredConns
		peakAt := s.storePeakUpdatedAt
		degraded := s.storeDegraded
		degradedAt := s.storeDegradedUpdatedAt
		s.mu.Unlock()

		store["peak_total_conns"] = peakTotal
		store["peak_acquired_conns"] = peakAcq
		store["peak_updated_at"] = formatOptionalTime(&peakAt)
		store["budget_threshold_acquired_conns"] = threshold
		store["budget_degrade_pct"] = pct
		store["budget_degraded"] = degraded
		store["budget_degraded_updated_at"] = formatOptionalTime(&degradedAt)
		store["budget_sampling"] = degraded
	}

	sidecars := futureSidecarStatus()
	probeStatus := s.getSidecarProbeCached(ctx)
	sidecars["future_mysql_probe_ok"] = probeStatus.MySQL.OK
	sidecars["future_mysql_probe_checked_at"] = formatOptionalTime(&probeStatus.MySQL.CheckedAt)
	sidecars["future_mysql_probe_error_type"] = strings.TrimSpace(probeStatus.MySQL.ErrorType)
	sidecars["future_mysql_probe_target_redact"] = probeStatus.MySQL.TargetRedact
	sidecars["future_kafka_probe_ok"] = probeStatus.Kafka.OK
	sidecars["future_kafka_probe_checked_at"] = formatOptionalTime(&probeStatus.Kafka.CheckedAt)
	sidecars["future_kafka_probe_error_type"] = strings.TrimSpace(probeStatus.Kafka.ErrorType)
	sidecars["future_kafka_probe_target_redact"] = probeStatus.Kafka.TargetRedact
	sidecars["future_kafka_probe_reachable_count"] = probeStatus.Kafka.ReachableCount
	sidecars["future_kafka_probe_total_count"] = probeStatus.Kafka.TotalCount
	if s.kafkaMirror != nil {
		snap := s.kafkaMirror.Snapshot()
		sidecars["future_kafka_active"] = snap.Enabled
		sidecars["future_kafka_write_mode"] = snap.Mode
		sidecars["future_kafka_topic"] = snap.Topic
		sidecars["future_kafka_writes"] = snap.TotalWrites
		sidecars["future_kafka_write_failures"] = snap.TotalWriteFailures
		sidecars["future_kafka_last_write_at"] = formatOptionalTime(snap.LastWriteAt)
		sidecars["future_kafka_last_error_type"] = strings.TrimSpace(snap.LastErrorType)
	} else if strings.TrimSpace(s.kafkaMirrorInitErrorType) != "" {
		sidecars["future_kafka_init_error_type"] = strings.TrimSpace(s.kafkaMirrorInitErrorType)
	}
	if s.mysqlShadow != nil {
		snap := s.mysqlShadow.Snapshot()
		sidecars["future_mysql_active"] = snap.Enabled
		sidecars["future_mysql_shadow_writes"] = snap.TotalWrites
		sidecars["future_mysql_shadow_deduped"] = snap.TotalDeduped
		sidecars["future_mysql_shadow_failures"] = snap.TotalWriteFailures
		sidecars["future_mysql_shadow_last_write_at"] = formatOptionalTime(snap.LastWriteAt)
		sidecars["future_mysql_shadow_last_error_type"] = strings.TrimSpace(snap.LastErrorType)
		sidecars["future_mysql_shadow_write_counts"] = snap.WriteCounts
		sidecars["future_mysql_shadow_event_writes"] = shadowEventWrites(snap.WriteCounts)
		sidecars["future_mysql_read_fallback_enabled"] = true
		sidecars["future_mysql_read_fallback_surfaces"] = "observations,reports,calls_search,top_errors"
		sidecars["future_mysql_read_fallback_hits"] = s.mysqlReadFallbackHitCount()
		sidecars["future_mysql_read_fallback_failures"] = s.mysqlReadFallbackFailCount()
		sidecars["future_mysql_read_mode"] = mysqlReadMode()
		sidecars["future_mysql_read_primary_active"] = s.mysqlReadPrimaryEnabled()
		sidecars["future_mysql_backfill_enabled"] = true
		sidecars["future_mysql_backfill_interval_seconds"] = envIntClamp("AUTO_SCRIBE_MYSQL_BACKFILL_INTERVAL_SECONDS", 900, 60, 24*3600)
		sidecars["future_mysql_backfill_window_seconds"] = envIntClamp("AUTO_SCRIBE_MYSQL_BACKFILL_WINDOW_SECONDS", 86400, 300, 30*24*3600)
		sidecars["future_mysql_backfill_limit"] = envIntClamp("AUTO_SCRIBE_MYSQL_BACKFILL_LIMIT", 1000, 1, 5000)
		sidecars["future_mysql_backfill_max_pages"] = envIntClamp("AUTO_SCRIBE_MYSQL_BACKFILL_MAX_PAGES", 20, 1, 200)
		sidecars["future_mysql_backfill_runs"] = s.mysqlBackfillRunCount()
		sidecars["future_mysql_backfill_last_at"] = formatOptionalTime(s.mysqlBackfillLastTime())
		sidecars["future_mysql_backfill_observations"] = s.mysqlBackfillObservationCount()
		sidecars["future_mysql_backfill_reports"] = s.mysqlBackfillReportCount()
		sidecars["future_mysql_backfill_error_type"] = s.mysqlBackfillErrorType()
		if snap.Enabled {
			sidecars["future_sidecars_takeover"] = "structured_shadow_only"
			sidecars["future_storage_role"] = "structured_shadow_write"
			store["write_mysql_candidate"] = "observations.insert,reports.insert,check_runs.start,check_runs.finish,action_runs.create,action_runs.update,pr_runs.create,pr_runs.update"
			store["read_mysql_candidate"] = "observations,reports,calls_search,top_errors"
		}
	} else if strings.TrimSpace(s.mysqlShadowInitErrorType) != "" {
		sidecars["future_mysql_shadow_init_error_type"] = strings.TrimSpace(s.mysqlShadowInitErrorType)
	}

	role := strings.ToLower(strings.TrimSpace(os.Getenv("AUTO_SCRIBE_ROLE")))
	if role != "worker" && role != "controller" {
		role = "controller"
	}

	s.mu.RLock()
	enqAt := s.lastEnqueueAt
	enqOK := s.lastEnqueueOK
	enqErrType := s.lastEnqueueErrorType
	enqTotal := s.totalEnqueueAttempts
	enqAccepted := s.totalEnqueueAccepted
	enqDeduped := s.totalEnqueueDeduped
	enqFailed := s.totalEnqueueFailed

	ingAt := s.lastIngestAt
	ingProcessed := s.lastIngestProcessed
	ingFailed := s.lastIngestFailed
	ingErrType := s.lastIngestErrorType
	ingTotalProcessed := s.totalIngestProcessed
	ingTotalFailed := s.totalIngestFailed

	wsAt := s.workspaceCleanupLastAt
	wsDeleted := s.workspaceCleanupLastDeleted
	wsErrType := s.workspaceCleanupLastErrorType
	wsDegraded := s.workspaceDegraded
	wsDegradedAt := s.workspaceDegradedUpdatedAt
	s.mu.RUnlock()

	lastEnqAt := ""
	if !enqAt.IsZero() {
		lastEnqAt = enqAt.UTC().Format(time.RFC3339)
	}
	lastIngAt := ""
	if !ingAt.IsZero() {
		lastIngAt = ingAt.UTC().Format(time.RFC3339)
	}
	lastWSAt := ""
	if !wsAt.IsZero() {
		lastWSAt = wsAt.UTC().Format(time.RFC3339)
	}
	lastWSDegradedAt := ""
	if !wsDegradedAt.IsZero() {
		lastWSDegradedAt = wsDegradedAt.UTC().Format(time.RFC3339)
	}

	return HealthStatus{
		OK:         true,
		Now:        now,
		InstanceID: instanceid.Get(),
		Version:    version.Info("auto-scribe"),
		Doctor:     doc,
		Providers:  providers,
		Scheduler: map[string]any{
			"started_at":                        s.startedAt.Format(time.RFC3339),
			"role":                              role,
			"collectors_interval_seconds":       envIntClamp("AUTO_SCRIBE_COLLECT_INTERVAL_SECONDS", 300, 30, 24*3600),
			"collectors_timeout_seconds":        envIntClamp("AUTO_SCRIBE_COLLECTOR_TIMEOUT_SECONDS", 5, 1, 60),
			"collectors_max_concurrency":        envIntClamp("AUTO_SCRIBE_COLLECTOR_MAX_CONCURRENCY", 4, 1, 32),
			"last_collect_at":                   s.lastCollectorAt(),
			"last_collect_failures":             s.lastCollectorFailures(),
			"last_collectors_enqueue_at":        lastEnqAt,
			"last_collectors_enqueue_ok":        enqOK,
			"last_collectors_enqueue_type":      strings.TrimSpace(enqErrType),
			"collectors_enqueue_total":          enqTotal,
			"collectors_enqueue_accepted":       enqAccepted,
			"collectors_enqueue_deduped":        enqDeduped,
			"collectors_enqueue_failed":         enqFailed,
			"queue_ingest_enabled":              envBool("AUTO_SCRIBE_QUEUE_INGEST_ENABLED", true),
			"queue_ingest_interval_ms":          envIntClamp("AUTO_SCRIBE_QUEUE_INGEST_INTERVAL_MS", 500, 100, 30_000),
			"queue_ingest_max_per_tick":         envIntClamp("AUTO_SCRIBE_QUEUE_INGEST_MAX_PER_TICK", 50, 1, 5000),
			"last_ingest_at":                    lastIngAt,
			"last_ingest_processed":             ingProcessed,
			"last_ingest_failed":                ingFailed,
			"last_ingest_error_type":            strings.TrimSpace(ingErrType),
			"ingest_total_processed":            ingTotalProcessed,
			"ingest_total_failed":               ingTotalFailed,
			"proposals_enabled":                 envBool("AUTO_SCRIBE_PROPOSALS_ENABLED", false),
			"pr_mode":                           string(s.prMode()),
			"github_pr_configured":              func() bool { b := s.prBroker(); return b != nil && b.Configured() }(),
			"proposal_note_max_bytes":           envIntClamp("AUTO_SCRIBE_PROPOSAL_NOTE_MAX_BYTES", 32*1024, 256, 512*1024),
			"proposal_patch_max_bytes":          envIntClamp("AUTO_SCRIBE_PROPOSAL_PATCH_MAX_BYTES", 256*1024, 1024, 2*1024*1024),
			"workspace_cleanup_enabled":         envBool("AUTO_SCRIBE_WORKSPACE_CLEANUP_ENABLED", true),
			"workspace_root_configured":         strings.TrimSpace(os.Getenv("AUTO_SCRIBE_WORKSPACE_ROOT")) != "",
			"workspace_last_cleanup_at":         lastWSAt,
			"workspace_last_cleanup_deleted":    wsDeleted,
			"workspace_last_cleanup_error_type": strings.TrimSpace(wsErrType),
			"workspace_degraded":                wsDegraded,
			"workspace_degraded_updated_at":     lastWSDegradedAt,
			"actions_mode":                      string(s.ActionsModeStatus().Effective),
			"actions_mode_source":               s.ActionsModeStatus().Source,
			"maintenance_interval_seconds":      envIntClamp("AUTO_SCRIBE_MAINTENANCE_INTERVAL_SECONDS", 600, 60, 24*3600),
			"last_maintenance_at":               s.lastMaintenanceAtString(),
			"last_maintenance_qualified":        s.lastMaintenanceQualifiedValue(),
			"last_maintenance_mode":             s.lastMaintenanceModeValue(),
			"last_maintenance_report_id":        s.lastMaintenanceReportIDValue(),
		},
		Queue:    queueStatus,
		Store:    store,
		Sidecars: sidecars,
	}
}

func futureSidecarStatus() map[string]any {
	mysqlURL := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_MYSQL_URL"))
	kafkaBootstrap := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_KAFKA_BOOTSTRAP"))

	status := map[string]any{
		"primary_store":                "postgres",
		"queue_store":                  "valkey",
		"future_mysql_configured":      mysqlURL != "",
		"future_mysql_active":          false,
		"future_kafka_configured":      kafkaBootstrap != "",
		"future_kafka_active":          false,
		"future_sidecars_ready":        mysqlURL != "" || kafkaBootstrap != "",
		"future_sidecars_takeover":     "manual_only",
		"future_storage_role":          "preprovisioned_only",
		"future_kafka_bootstrap_count": splitCSVCount(kafkaBootstrap),
	}
	if mysqlURL != "" {
		status["future_mysql_fp"] = collector.Fingerprint("autoscribe_mysql", mysqlURL)
	}
	if kafkaBootstrap != "" {
		status["future_kafka_fp"] = collector.Fingerprint("autoscribe_kafka", kafkaBootstrap)
	}
	return status
}

func splitCSVCount(raw string) int {
	count := 0
	for _, part := range strings.Split(strings.TrimSpace(raw), ",") {
		if strings.TrimSpace(part) != "" {
			count++
		}
	}
	return count
}

func mysqlReadMode() string {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv("AUTO_SCRIBE_MYSQL_READ_MODE")))
	switch raw {
	case "primary", "primary_prefer", "prefer", "mysql_primary":
		return "primary_prefer"
	default:
		return "fallback"
	}
}

func (s *Service) mysqlReadPrimaryEnabled() bool {
	return s != nil && s.mysqlShadow != nil && mysqlReadMode() == "primary_prefer"
}

func (s *Service) recordMySQLBackfill(obs int64, reports int64, errType string) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mysqlBackfillRuns++
	s.mysqlBackfillObs = obs
	s.mysqlBackfillReports = reports
	s.mysqlBackfillLastAt = time.Now().UTC()
	s.mysqlBackfillLastErrorType = strings.TrimSpace(errType)
}

func (s *Service) mysqlBackfillRunCount() int64 {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mysqlBackfillRuns
}

func (s *Service) mysqlBackfillObservationCount() int64 {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mysqlBackfillObs
}

func (s *Service) mysqlBackfillReportCount() int64 {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mysqlBackfillReports
}

func (s *Service) mysqlBackfillLastTime() *time.Time {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.mysqlBackfillLastAt.IsZero() {
		return nil
	}
	at := s.mysqlBackfillLastAt
	return &at
}

func (s *Service) mysqlBackfillErrorType() string {
	if s == nil {
		return ""
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return strings.TrimSpace(s.mysqlBackfillLastErrorType)
}

func (s *Service) noteMySQLReadFallback(ok bool) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if ok {
		s.mysqlReadFallbackHits++
	} else {
		s.mysqlReadFallbackFails++
	}
}

func (s *Service) mysqlReadFallbackHitCount() int64 {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mysqlReadFallbackHits
}

func (s *Service) mysqlReadFallbackFailCount() int64 {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mysqlReadFallbackFails
}

func shadowEventWrites(counts map[string]int64) int64 {
	if len(counts) == 0 {
		return 0
	}
	var total int64
	for _, key := range []string{
		"reports.insert",
		"check_runs.start",
		"check_runs.finish",
		"action_runs.create",
		"action_runs.update",
		"pr_runs.create",
		"pr_runs.update",
	} {
		total += counts[key]
	}
	return total
}

func (s *Service) getSidecarProbeCached(ctx context.Context) sidecarProbeStatus {
	s.mu.RLock()
	last := s.lastSidecarProbe
	at := s.lastSidecarProbeAt
	s.mu.RUnlock()
	if !at.IsZero() && time.Since(at) < 2*time.Minute {
		return last
	}
	s.refreshSidecarProbe(ctx)
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastSidecarProbe
}

func (s *Service) refreshSidecarProbe(ctx context.Context) {
	mysqlURL := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_MYSQL_URL"))
	kafkaBootstrap := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_KAFKA_BOOTSTRAP"))

	out := sidecarProbeStatus{
		MySQL: probeMySQLTarget(ctx, mysqlURL),
		Kafka: probeKafkaTargets(ctx, kafkaBootstrap),
	}
	now := time.Now().UTC()
	s.mu.Lock()
	s.lastSidecarProbe = out
	s.lastSidecarProbeAt = now
	s.mu.Unlock()
}

func probeMySQLTarget(ctx context.Context, raw string) tcpProbeStatus {
	status := tcpProbeStatus{Configured: strings.TrimSpace(raw) != "", TargetRedact: true}
	if !status.Configured {
		return status
	}
	status.TotalCount = 1
	target, err := mysqlDialTarget(raw)
	if err != nil {
		status.CheckedAt = time.Now().UTC()
		status.ErrorType = "invalid_mysql_target"
		return status
	}
	status.OK = tcpDialReachable(ctx, target, 1500*time.Millisecond)
	status.CheckedAt = time.Now().UTC()
	if status.OK {
		status.ReachableCount = 1
	} else {
		status.ErrorType = "dial_failed"
	}
	return status
}

func probeKafkaTargets(ctx context.Context, raw string) tcpProbeStatus {
	targets := parseKafkaBootstrapTargets(raw)
	status := tcpProbeStatus{
		Configured:   len(targets) > 0,
		TargetRedact: true,
		TotalCount:   len(targets),
	}
	if !status.Configured {
		return status
	}
	reachable := 0
	for _, target := range targets {
		if tcpDialReachable(ctx, target, 1500*time.Millisecond) {
			reachable++
		}
	}
	status.CheckedAt = time.Now().UTC()
	status.ReachableCount = reachable
	status.OK = reachable == len(targets)
	if !status.OK {
		status.ErrorType = "dial_failed"
	}
	return status
}

func mysqlDialTarget(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", errors.New("empty")
	}
	if strings.Contains(s, "://") {
		u, err := neturl.Parse(s)
		if err != nil {
			return "", err
		}
		host := strings.TrimSpace(u.Host)
		if host == "" {
			return "", errors.New("missing host")
		}
		if _, _, err := net.SplitHostPort(host); err == nil {
			return host, nil
		}
		return net.JoinHostPort(host, "3306"), nil
	}
	if strings.Contains(s, "@tcp(") {
		start := strings.Index(s, "@tcp(")
		end := strings.Index(s[start+5:], ")")
		if start >= 0 && end >= 0 {
			host := strings.TrimSpace(s[start+5 : start+5+end])
			if host != "" {
				return host, nil
			}
		}
	}
	if _, _, err := net.SplitHostPort(s); err == nil {
		return s, nil
	}
	return "", errors.New("unsupported mysql target")
}

func parseKafkaBootstrapTargets(raw string) []string {
	out := make([]string, 0, 4)
	seen := map[string]struct{}{}
	for _, part := range strings.Split(strings.TrimSpace(raw), ",") {
		target := strings.TrimSpace(part)
		if target == "" {
			continue
		}
		if _, _, err := net.SplitHostPort(target); err != nil {
			continue
		}
		if _, ok := seen[target]; ok {
			continue
		}
		seen[target] = struct{}{}
		out = append(out, target)
	}
	return out
}

func tcpDialReachable(ctx context.Context, target string, timeout time.Duration) bool {
	dialCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	conn, err := (&net.Dialer{}).DialContext(dialCtx, "tcp", target)
	if err != nil {
		return false
	}
	_ = conn.Close()
	return true
}

func (s *Service) lastCollectorAt() string {
	if s == nil {
		return ""
	}
	s.mu.RLock()
	at := s.lastCollectAt
	s.mu.RUnlock()
	if at.IsZero() {
		return ""
	}
	return at.UTC().Format(time.RFC3339)
}

func (s *Service) lastCollectorFailures() int {
	if s == nil {
		return 0
	}
	s.mu.RLock()
	results := s.lastCollect
	s.mu.RUnlock()
	fail := 0
	for _, r := range results {
		if !r.OK {
			fail++
		}
	}
	return fail
}

func (s *Service) lastMaintenanceAtString() string {
	if s == nil {
		return ""
	}
	s.mu.RLock()
	at := s.lastMaintenanceAt
	s.mu.RUnlock()
	if at.IsZero() {
		return ""
	}
	return at.UTC().Format(time.RFC3339)
}

func (s *Service) lastMaintenanceQualifiedValue() any {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	q := s.lastMaintenanceQualified
	s.mu.RUnlock()
	if q == nil {
		return nil
	}
	return *q
}

func (s *Service) lastMaintenanceModeValue() string {
	if s == nil {
		return ""
	}
	s.mu.RLock()
	mode := s.lastMaintenanceMode
	s.mu.RUnlock()
	return mode
}

func (s *Service) lastMaintenanceReportIDValue() any {
	if s == nil {
		return nil
	}
	s.mu.RLock()
	id := s.lastMaintenanceReportID
	s.mu.RUnlock()
	if id == 0 {
		return nil
	}
	return id
}

func (s *Service) doctorLoop(ctx context.Context) {
	t := time.NewTicker(10 * time.Minute)
	defer t.Stop()

	// Prime quickly.
	s.refreshDoctor(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.refreshDoctor(ctx)
		}
	}
}

func (s *Service) getDoctorCached(ctx context.Context) DoctorStatus {
	s.mu.RLock()
	last := s.lastDoctor
	at := s.lastDoctorAt
	s.mu.RUnlock()
	if !at.IsZero() && time.Since(at) < 2*time.Minute {
		return last
	}
	s.refreshDoctor(ctx)
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lastDoctor
}

func (s *Service) refreshDoctor(ctx context.Context) {
	node := checkTool(ctx, "node", []string{"--version"})
	codex := checkTool(ctx, "codex", []string{"--version"})

	out := DoctorStatus{Node: node, Codex: codex}
	s.mu.Lock()
	s.lastDoctor = out
	s.lastDoctorAt = time.Now().UTC()
	s.mu.Unlock()
}

func checkTool(ctx context.Context, name string, args []string) ToolStatus {
	_, err := exec.LookPath(name)
	if err != nil {
		return ToolStatus{OK: false, Found: false, Error: "not_found"}
	}
	cctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(cctx, name, args...)
	b, err := cmd.CombinedOutput()
	if err != nil {
		return ToolStatus{OK: false, Found: true, Error: "exec_failed"}
	}
	v := string(b)
	v = strings.TrimSpace(v)
	return ToolStatus{OK: true, Found: true, Version: v}
}

func (s *Service) cleanupLoop(ctx context.Context) {
	if s == nil || s.store == nil {
		return
	}
	interval := envIntClamp("AUTO_SCRIBE_CLEANUP_INTERVAL_SECONDS", 3600, 60, 24*3600)
	retentionDays := envIntClamp("AUTO_SCRIBE_RETENTION_DAYS", 14, 1, 365)

	// Prime once.
	if _, err := s.store.Cleanup(ctx, retentionDays); err != nil {
		s.logger.Error("cleanup failed", "err", err)
	}

	t := time.NewTicker(time.Duration(interval) * time.Second)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if _, err := s.store.Cleanup(ctx, retentionDays); err != nil {
				s.logger.Error("cleanup failed", "err", err)
			}
		}
	}
}

func (s *Service) heartbeatLoop(ctx context.Context) {
	if s == nil || s.store == nil {
		return
	}
	interval := envIntClamp("AUTO_SCRIBE_CHECK_INTERVAL_SECONDS", 600, 30, 24*3600)

	// Prime once.
	s.runHeartbeatCheck(ctx)

	t := time.NewTicker(time.Duration(interval) * time.Second)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.runHeartbeatCheck(ctx)
		}
	}
}

func (s *Service) runHeartbeatCheck(ctx context.Context) {
	if s == nil || s.store == nil {
		return
	}
	cr, err := s.store.StartCheckRun(ctx, "heartbeat", nil)
	if err != nil {
		s.logger.Error("heartbeat start failed", "err", err)
		return
	}

	providers := []probe.Status{}
	if s.probes != nil {
		providers = s.probes.List()
	}
	bad := 0
	for _, p := range providers {
		if p.KeySet && !p.LastOK {
			bad++
		}
	}

	details, _ := json.Marshal(map[string]any{
		"providers_total": len(providers),
		"providers_bad":   bad,
	})
	_ = s.store.InsertObservation(ctx, pgstore.Observation{
		Severity: "info",
		Source:   "heartbeat",
		Summary:  "heartbeat check",
		Details:  details,
	})

	qualified := bad == 0
	summary := "ok"
	if !qualified {
		summary = "providers_unhealthy"
	}
	_ = s.store.FinishCheckRun(ctx, cr.ID, &qualified, "finished", &summary)
}

func (s *Service) collectorLoop(ctx context.Context) {
	if s == nil || s.collectors == nil || s.collectorRunner == nil {
		return
	}
	if !envBool("AUTO_SCRIBE_COLLECT_ENABLED", true) {
		return
	}
	interval := envIntClamp("AUTO_SCRIBE_COLLECT_INTERVAL_SECONDS", 300, 30, 24*3600)

	// Prime once.
	s.runCollectors(ctx)

	t := time.NewTicker(time.Duration(interval) * time.Second)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.runCollectors(ctx)
		}
	}
}

func (s *Service) runCollectors(ctx context.Context) {
	if s == nil || s.collectors == nil || s.collectorRunner == nil {
		return
	}

	budget := storeBudgetStatus{}
	runner := s.collectorRunner
	if s.store != nil && s.store.Pool() != nil {
		budget = s.storeBudgetTick(ctx)
		cfg := runner.Config()
		if budget.Degraded {
			degradedMaxC := envIntClamp("AUTO_SCRIBE_COLLECTOR_MAX_CONCURRENCY_DEGRADED", 1, 1, cfg.MaxConcurrency)
			runner = collector.NewRunner(collector.Config{Timeout: cfg.Timeout, MaxConcurrency: degradedMaxC})
		}
	}

	results := runner.Run(ctx, s.collectors.List())
	now := time.Now().UTC()
	s.mu.Lock()
	s.lastCollectAt = now
	s.lastCollect = results
	s.mu.Unlock()

	if s.store == nil {
		// Worker mode (no store): enqueue batches so controller can persist evidence,
		// reducing PG connection footprint when scaling workers.
		if s.queue != nil {
			intervalSec := envIntClamp("AUTO_SCRIBE_COLLECT_INTERVAL_SECONDS", 300, 30, 24*3600)
			bucket := (now.Unix() / int64(intervalSec)) * int64(intervalSec)

			if s.redis != nil && envBool("AUTO_SCRIBE_COLLECT_LEASE_ENABLED", true) {
				ttlFallback := minInt(120, intervalSec)
				ttlSec := envIntClamp("AUTO_SCRIBE_COLLECT_LEASE_TTL_SECONDS", ttlFallback, 5, intervalSec)
				holder := strings.TrimSpace(s.workerID())
				if holder == "" {
					holder = "as-" + instanceid.Get()
				}
				leaseKey := "as:lease:collectors:v1:" + strconvI64(bucket)
				ok, err := platredis.AcquireLease(ctx, s.redis, leaseKey, holder, time.Duration(ttlSec)*time.Second)
				if err != nil {
					s.logger.Warn("collectors lease acquire failed", "err", err)
				} else if !ok {
					s.mu.Lock()
					s.lastEnqueueAt = now
					s.lastEnqueueOK = false
					s.lastEnqueueErrorType = "lease_held"
					s.totalEnqueueAttempts++
					s.totalEnqueueFailed++
					s.mu.Unlock()
					return
				}
			}

			enqueued, err := s.enqueueCollectorsBatch(ctx, now, results)
			errType := ""
			if err != nil {
				errType = collector.ClassifyError(err)
				if errType == "" {
					errType = "enqueue_failed"
				}
				s.logger.Warn("collectors batch enqueue failed", "err", err)
			} else if !enqueued {
				errType = "deduped"
			}

			s.mu.Lock()
			s.lastEnqueueAt = now
			s.lastEnqueueOK = err == nil && enqueued
			s.lastEnqueueErrorType = errType
			s.totalEnqueueAttempts++
			if err != nil {
				s.totalEnqueueFailed++
			} else if enqueued {
				s.totalEnqueueAccepted++
			} else {
				s.totalEnqueueDeduped++
			}
			s.mu.Unlock()

			for _, r := range results {
				if !r.OK {
					s.logger.Warn("collector failed", "name", r.Name, "type", r.ErrorType)
				}
			}
			return
		}

		// No evidence store configured; keep last results in memory and log.
		for _, r := range results {
			if !r.OK {
				s.logger.Warn("collector failed", "name", r.Name, "type", r.ErrorType)
			}
		}
		return
	}

	meta, _ := json.Marshal(map[string]any{
		"collectors": len(results),
		"timeout_s":  s.collectorRunner.Config().Timeout.Seconds(),
		"max_c":      s.collectorRunner.Config().MaxConcurrency,
	})
	cr, err := s.store.StartCheckRun(ctx, "collectors", meta)
	if err != nil {
		s.logger.Error("collector check start failed", "err", err)
		return
	}

	fail := 0
	for _, r := range results {
		if !r.OK {
			fail++
		}
		ins := r
		if budget.Degraded {
			ins.Observations = filterObservationsForDegraded(ins.Observations)
		}
		insertCollectorResult(ctx, s.store, ins)
	}

	s.credentialsProtectionTick(ctx, results)

	qualified := fail == 0
	summary := "ok"
	if !qualified {
		summary = "collector_failed"
	}
	_ = s.store.FinishCheckRun(ctx, cr.ID, &qualified, "finished", &summary)
}

func insertCollectorResult(ctx context.Context, store *pgstore.Store, r collector.Result) {
	if store == nil {
		return
	}

	anyInserted := false
	for _, o := range r.Observations {
		po := pgstore.Observation{
			ObservedAt: time.Now().UTC(),
			Severity:   strings.TrimSpace(o.Severity),
			Source:     strings.TrimSpace(o.Source),
			Summary:    strings.TrimSpace(o.Summary),
			Details:    o.Details,
			ObjectType: o.ObjectType,
			ObjectID:   o.ObjectID,
			Tags:       o.Tags,
		}
		if po.Source == "" {
			po.Source = "collector/" + strings.TrimSpace(r.Name)
		}
		if po.Summary == "" {
			po.Summary = "collector observation"
		}
		if err := store.InsertObservation(ctx, po); err == nil {
			anyInserted = true
		}
	}

	if r.Err == nil || anyInserted {
		return
	}

	// Ensure a failure always writes an Observation, without leaking internal details.
	details, _ := json.Marshal(map[string]any{
		"collector":      r.Name,
		"ok":             false,
		"duration_ms":    r.Duration.Milliseconds(),
		"error_type":     r.ErrorType,
		"error_fp":       collector.Fingerprint(r.ErrorType, publicerror.SanitizeMessage(r.Err.Error(), 200)),
		"message_redact": true,
	})
	_ = store.InsertObservation(ctx, pgstore.Observation{
		ObservedAt: time.Now().UTC(),
		Severity:   "warning",
		Source:     "collector/" + strings.TrimSpace(r.Name),
		Summary:    "collector failed",
		Details:    details,
		Tags:       []string{"alert"},
	})
}

func (s *Service) credentialsProtectionTick(ctx context.Context, results []collector.Result) {
	if s == nil || s.store == nil {
		return
	}

	var ov *collector.OAuthOverview
	for _, r := range results {
		if !strings.EqualFold(strings.TrimSpace(r.Name), "oauth_pool") {
			continue
		}
		for _, o := range r.Observations {
			if strings.TrimSpace(o.Source) != "credentials/oauth_overview" || len(o.Details) == 0 {
				continue
			}
			var parsed collector.OAuthOverview
			if err := json.Unmarshal(o.Details, &parsed); err == nil {
				ov = &parsed
				break
			}
		}
	}
	if ov == nil || !ov.Configured {
		return
	}

	curActive := false
	if prev, err := s.store.LatestObservationBySource(ctx, "credentials/protection_mode"); err == nil && prev != nil && len(prev.Details) > 0 {
		var m struct {
			Active bool `json:"active"`
		}
		if json.Unmarshal(prev.Details, &m) == nil {
			curActive = m.Active
		}
	}

	wantActive := ov.ProtectionRecommended
	if wantActive == curActive {
		return
	}

	impact := []string{}
	if wantActive && s.ActionsModeStatus().Effective == actions.ModeAuto {
		if _, err := s.ActionsSetMode(ctx, authz.Actor{Role: authz.RoleOps}, string(actions.ModeOAuthManualOnly)); err == nil {
			impact = append(impact, "actions_mode_override:oauth_manual_only")
		} else {
			impact = append(impact, "actions_mode_override_failed")
		}
	}

	sev := "info"
	sum := "credentials protection mode exited"
	tags := []string{"credentials", "audit"}
	if wantActive {
		sev = "warning"
		sum = "credentials protection mode entered"
		tags = append(tags, "alert")
	}
	details, _ := json.Marshal(map[string]any{
		"active":            wantActive,
		"reasons":           ov.ProtectionReasons,
		"impact":            impact,
		"snapshot":          map[string]any{"total": ov.Total, "active": ov.Active, "anomaly": ov.AnomalyCount, "deadish": ov.DeadishCount},
		"credential_redact": true,
		"target_redact":     true,
	})
	_ = s.store.InsertObservation(ctx, pgstore.Observation{
		ObservedAt: time.Now().UTC(),
		Severity:   sev,
		Source:     "credentials/protection_mode",
		Summary:    sum,
		Details:    details,
		Tags:       tags,
	})
}

type storeBudgetStatus struct {
	Configured bool `json:"configured"`

	MaxConns      int32 `json:"max_conns"`
	TotalConns    int32 `json:"total_conns"`
	AcquiredConns int32 `json:"acquired_conns"`
	IdleConns     int32 `json:"idle_conns"`

	ThresholdAcquiredConns int32 `json:"threshold_acquired_conns"`
	DegradePct             int   `json:"degrade_pct"`

	Degraded bool `json:"degraded"`
	Sampling bool `json:"sampling"`

	PeakTotalConns    int32   `json:"peak_total_conns"`
	PeakAcquiredConns int32   `json:"peak_acquired_conns"`
	PeakUpdatedAt     *string `json:"peak_updated_at,omitempty"`

	DegradedUpdatedAt *string `json:"degraded_updated_at,omitempty"`
}

func (s *Service) storeBudgetTick(ctx context.Context) storeBudgetStatus {
	if s == nil || s.store == nil || s.store.Pool() == nil {
		return storeBudgetStatus{Configured: false}
	}
	st := s.store.Pool().Stat()
	max := st.MaxConns()
	total := st.TotalConns()
	acq := st.AcquiredConns()
	idle := st.IdleConns()

	pct := envIntClamp("AUTO_SCRIBE_STORE_ACQUIRED_CONN_DEGRADE_PCT", 80, 10, 100)
	threshold := int32(0)
	if max > 0 {
		threshold = max * int32(pct) / 100
		if threshold < 1 {
			threshold = 1
		}
		if threshold > max {
			threshold = max
		}
	} else {
		threshold = int32(envIntClamp("AUTO_SCRIBE_STORE_ACQUIRED_CONN_DEGRADE_ABS", 8, 1, 1000))
	}
	degraded := threshold > 0 && acq >= threshold
	sampling := degraded

	now := time.Now().UTC()
	cooldownSec := envIntClamp("AUTO_SCRIBE_STORE_BUDGET_ALERT_COOLDOWN_SECONDS", 300, 30, 3600)

	shouldAlert := false
	var peakAt time.Time
	var degradedAt time.Time
	var peakTotal int32
	var peakAcq int32

	s.mu.Lock()
	if total > s.storePeakTotalConns {
		s.storePeakTotalConns = total
		s.storePeakUpdatedAt = now
	}
	if acq > s.storePeakAcquiredConns {
		s.storePeakAcquiredConns = acq
		s.storePeakUpdatedAt = now
	}
	peakTotal = s.storePeakTotalConns
	peakAcq = s.storePeakAcquiredConns
	peakAt = s.storePeakUpdatedAt

	if degraded != s.storeDegraded {
		s.storeDegraded = degraded
		s.storeDegradedUpdatedAt = now
	}
	degradedAt = s.storeDegradedUpdatedAt

	if degraded {
		if s.storeBudgetLastAlertAt.IsZero() || now.Sub(s.storeBudgetLastAlertAt) >= time.Duration(cooldownSec)*time.Second {
			shouldAlert = true
			s.storeBudgetLastAlertAt = now
		}
	}
	s.mu.Unlock()

	if shouldAlert {
		details, _ := json.Marshal(map[string]any{
			"max_conns":      max,
			"total_conns":    total,
			"acquired_conns": acq,
			"idle_conns":     idle,
			"threshold":      threshold,
			"degrade_pct":    pct,
			"degraded":       degraded,
			"sampling":       sampling,
			"target_redact":  true,
		})
		_ = s.store.InsertObservation(ctx, pgstore.Observation{
			ObservedAt: now,
			Severity:   "warning",
			Source:     "store/budget",
			Summary:    "store connection budget high",
			Details:    details,
			Tags:       []string{"alert"},
		})
	}

	out := storeBudgetStatus{
		Configured:             true,
		MaxConns:               max,
		TotalConns:             total,
		AcquiredConns:          acq,
		IdleConns:              idle,
		ThresholdAcquiredConns: threshold,
		DegradePct:             pct,
		Degraded:               degraded,
		Sampling:               sampling,
		PeakTotalConns:         peakTotal,
		PeakAcquiredConns:      peakAcq,
		PeakUpdatedAt:          formatOptionalTime(&peakAt),
		DegradedUpdatedAt:      formatOptionalTime(&degradedAt),
	}
	return out
}

func filterObservationsForDegraded(obs []collector.Observation) []collector.Observation {
	if len(obs) == 0 {
		return obs
	}
	out := make([]collector.Observation, 0, len(obs))
	for _, o := range obs {
		sev := strings.ToLower(strings.TrimSpace(o.Severity))
		if sev == "warning" || sev == "error" {
			out = append(out, o)
			continue
		}
		if hasTag(o.Tags, "alert") {
			out = append(out, o)
			continue
		}
	}
	return out
}

func hasTag(tags []string, want string) bool {
	w := strings.ToLower(strings.TrimSpace(want))
	for _, t := range tags {
		if strings.ToLower(strings.TrimSpace(t)) == w {
			return true
		}
	}
	return false
}

func (s *Service) maintenanceLoop(ctx context.Context) {
	if s == nil || s.store == nil {
		return
	}
	interval := envIntClamp("AUTO_SCRIBE_MAINTENANCE_INTERVAL_SECONDS", 600, 60, 24*3600)

	// Prime once.
	s.runMaintenanceCheck(ctx)

	t := time.NewTicker(time.Duration(interval) * time.Second)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.runMaintenanceCheck(ctx)
		}
	}
}

func (s *Service) mysqlShadowBackfillLoop(ctx context.Context) {
	if s == nil || s.store == nil || s.mysqlShadow == nil {
		return
	}
	interval := envIntClamp("AUTO_SCRIBE_MYSQL_BACKFILL_INTERVAL_SECONDS", 900, 60, 24*3600)
	s.runMySQLShadowBackfill(ctx)

	t := time.NewTicker(time.Duration(interval) * time.Second)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			s.runMySQLShadowBackfill(ctx)
		}
	}
}

func (s *Service) runMySQLShadowBackfill(ctx context.Context) {
	if s == nil || s.store == nil || s.mysqlShadow == nil {
		return
	}
	windowSec := envIntClamp("AUTO_SCRIBE_MYSQL_BACKFILL_WINDOW_SECONDS", 86400, 300, 30*24*3600)
	limit := envIntClamp("AUTO_SCRIBE_MYSQL_BACKFILL_LIMIT", 1000, 1, 5000)
	maxPages := envIntClamp("AUTO_SCRIBE_MYSQL_BACKFILL_MAX_PAGES", 20, 1, 200)
	now := time.Now().UTC()
	since := now.Add(-time.Duration(windowSec) * time.Second)

	obsCount, err := s.backfillObservationWindow(ctx, since, now.Add(5*time.Second), limit, maxPages)
	if err != nil {
		s.recordMySQLBackfill(obsCount, 0, collector.ClassifyError(err))
		return
	}

	reportCount, err := s.backfillReportWindow(ctx, since, limit, maxPages)
	s.recordMySQLBackfill(obsCount, reportCount, collector.ClassifyError(err))
}

func (s *Service) backfillObservationWindow(ctx context.Context, since time.Time, until time.Time, limit int, maxPages int) (int64, error) {
	if s == nil || s.store == nil {
		return 0, errors.New("store_not_configured")
	}
	var total int64
	for page := 0; page < maxPages; page++ {
		rows, err := s.store.ListObservations(ctx, pgstore.ObservationListQuery{
			Since:  since,
			Until:  until,
			Limit:  limit,
			Offset: page * limit,
		})
		if err != nil {
			return total, err
		}
		if len(rows) == 0 {
			return total, nil
		}
		reverseObservationRows(rows)
		n, err := s.backfillObservationRows(ctx, rows)
		total += n
		if err != nil {
			return total, err
		}
		if len(rows) < limit {
			return total, nil
		}
	}
	return total, nil
}

func (s *Service) backfillReportWindow(ctx context.Context, since time.Time, limit int, maxPages int) (int64, error) {
	if s == nil || s.store == nil {
		return 0, errors.New("store_not_configured")
	}
	var total int64
	for page := 0; page < maxPages; page++ {
		rows, err := s.store.ListReports(ctx, limit, page*limit)
		if err != nil {
			return total, err
		}
		if len(rows) == 0 {
			return total, nil
		}
		reverseReportRows(rows)
		n, err := s.backfillReportRows(ctx, rows, since)
		total += n
		if err != nil {
			return total, err
		}
		if len(rows) < limit {
			return total, nil
		}
	}
	return total, nil
}

func (s *Service) backfillObservationRows(ctx context.Context, rows []pgstore.ObservationRow) (int64, error) {
	if s == nil || s.mysqlShadow == nil {
		return 0, errors.New("mysql_shadow_not_configured")
	}
	var count int64
	for _, row := range rows {
		item := pgstore.Observation{
			ObservedAt: row.ObservedAt,
			Severity:   row.Severity,
			Source:     row.Source,
			Summary:    row.Summary,
			Details:    append([]byte(nil), row.Details...),
			Tags:       append([]string(nil), row.Tags...),
		}
		if row.ObjectType != nil {
			v := strings.TrimSpace(*row.ObjectType)
			if v != "" {
				item.ObjectType = &v
			}
		}
		if row.ObjectID != nil {
			v := strings.TrimSpace(*row.ObjectID)
			if v != "" {
				item.ObjectID = &v
			}
		}
		if err := s.mysqlShadow.MirrorObservation(ctx, item); err != nil {
			return count, err
		}
		count++
	}
	return count, nil
}

func (s *Service) backfillReportRows(ctx context.Context, rows []pgstore.ReportRow, since time.Time) (int64, error) {
	if s == nil || s.mysqlShadow == nil {
		return 0, errors.New("mysql_shadow_not_configured")
	}
	var count int64
	for _, row := range rows {
		if !row.CreatedAt.IsZero() && row.CreatedAt.Before(since) {
			continue
		}
		if err := s.mysqlShadow.MirrorReport(ctx, row.ID, row.CheckRunID, row.Title, row.BodyMarkdown, row.Payload); err != nil {
			return count, err
		}
		count++
	}
	return count, nil
}

func reverseObservationRows(rows []pgstore.ObservationRow) {
	for i, j := 0, len(rows)-1; i < j; i, j = i+1, j-1 {
		rows[i], rows[j] = rows[j], rows[i]
	}
}

func reverseReportRows(rows []pgstore.ReportRow) {
	for i, j := 0, len(rows)-1; i < j; i, j = i+1, j-1 {
		rows[i], rows[j] = rows[j], rows[i]
	}
}

func (s *Service) runMaintenanceCheck(ctx context.Context) {
	if s == nil || s.store == nil {
		return
	}

	realTag := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_MAINTENANCE_REAL_OK_TAG"))
	if realTag == "" {
		realTag = "real_call_ok"
	}
	realWindowSec := envIntClamp("AUTO_SCRIBE_MAINTENANCE_REAL_OK_WINDOW_SECONDS", 1800, 60, 7*24*3600)
	realMinOK := envIntClamp("AUTO_SCRIBE_MAINTENANCE_REAL_OK_MIN", 1, 0, 1000000)
	okPctMin := envIntClamp("AUTO_SCRIBE_MAINTENANCE_SYNTHETIC_OK_PCT_MIN", 100, 1, 100)

	meta, _ := json.Marshal(map[string]any{
		"real_tag":                realTag,
		"real_window_seconds":     realWindowSec,
		"real_min_ok":             realMinOK,
		"synthetic_ok_pct_min":    okPctMin,
		"synthetic_steps_present": strings.TrimSpace(os.Getenv("AUTO_SCRIBE_SYNTHETIC_STEPS")) != "",
	})
	cr, err := s.store.StartCheckRun(ctx, "maintenance", meta)
	if err != nil {
		s.logger.Error("maintenance start failed", "err", err)
		return
	}

	mode := "synthetic"
	suggestions := []string{}
	preflight, pfSuggestions, pfQualified := s.runPreflight(ctx, cr.ID)
	suggestions = append(suggestions, pfSuggestions...)

	realSince := time.Now().UTC().Add(-time.Duration(realWindowSec) * time.Second)
	realOKCount, realErr := s.store.CountObservationsWithTagSince(ctx, realTag, realSince)
	if realErr != nil {
		suggestions = append(suggestions, "缺少真实调用证据取证能力：请补齐调用日志/Trace/审计信号并写入 Observation（标记 real_call_ok）。")
	}
	if realErr == nil && realMinOK > 0 && int(realOKCount) >= realMinOK {
		mode = "real"
	}

	var synthRun *synthetic.Run
	var synthErr error
	if mode == "synthetic" {
		steps, err := synthetic.StepsFromEnv()
		switch {
		case err != nil:
			synthErr = err
			suggestions = append(suggestions, "Synthetic 配置无效：请修复 AUTO_SCRIBE_SYNTHETIC_STEPS（必须幂等 + 隔离账号/上下文）。")
		case len(steps) == 0:
			synthErr = errors.New("no_synthetic_steps")
			suggestions = append(suggestions, "Synthetic 未配置：请设置 AUTO_SCRIBE_SYNTHETIC_STEPS（仅允许幂等路径 + 隔离账号）。")
		default:
			clientTimeoutMS := envIntClamp("AUTO_SCRIBE_SYNTHETIC_CLIENT_TIMEOUT_MS", 10000, 100, 60000)
			maxAttempts := envIntClamp("AUTO_SCRIBE_SYNTHETIC_MAX_ATTEMPTS", 1, 1, 3)
			run, err := synthetic.Execute(ctx, steps, synthetic.Options{
				Client:      &http.Client{Timeout: time.Duration(clientTimeoutMS) * time.Millisecond},
				MaxAttempts: maxAttempts,
			})
			synthRun = &run
			synthErr = err
		}
	}

	qualified := false
	switch {
	case mode == "real":
		qualified = true
	case synthRun != nil:
		okCount := 0
		for _, r := range synthRun.Results {
			if r.OK {
				okCount++
			}
		}
		pct := 0
		if len(synthRun.Results) > 0 {
			pct = (okCount * 100) / len(synthRun.Results)
		}
		qualified = pct >= okPctMin
		if !qualified {
			suggestions = append(suggestions, "Synthetic 未达标：请先排查依赖与错误聚合（/errors/top），再评估是否需要止血动作。")
		}
	}

	tags := []string{"maintenance"}
	preflightGates := envBool("AUTO_SCRIBE_PREFLIGHT_GATES_QUALIFICATION", true)
	if preflightGates && !pfQualified {
		qualified = false
		tags = append(tags, "ops_contract_gap")
		suggestions = append(suggestions, "Preflight 未通过：本周期按“观测/契约缺口”判定为不合格；请先补齐缺口再恢复自动治理。")
	}

	title := "维护合格"
	severity := "info"
	summary := "qualified"
	if !qualified {
		title = "维护不合格"
		severity = "warning"
		summary = "unqualified"
		tags = append(tags, "alert")
	}

	reportBody := buildMaintenanceReportBody(mode, realTag, realOKCount, realWindowSec, realMinOK, synthRun, okPctMin, suggestions, preflightMarkdown(preflight))
	payload, _ := json.Marshal(map[string]any{
		"mode":                 mode,
		"qualified":            qualified,
		"real_ok_count":        realOKCount,
		"real_tag":             realTag,
		"real_window_seconds":  realWindowSec,
		"real_min_ok":          realMinOK,
		"synthetic":            synthRun,
		"synthetic_error_type": collector.ClassifyError(synthErr),
		"synthetic_error_fp": collector.Fingerprint(
			collector.ClassifyError(synthErr),
			publicerror.SanitizeMessage(errString(synthErr), 200),
		),
		"synthetic_ok_pct_min": okPctMin,
		"suggestions":          suggestions,
		"preflight":            preflight,
		"preflight_gates":      preflightGates,
		"target_redact":        true,
		"credential_redact":    true,
	})
	checkRunID := cr.ID
	reportID, repErr := s.store.InsertReport(ctx, &checkRunID, title, &reportBody, payload)
	if repErr != nil {
		s.logger.Error("maintenance report insert failed", "err", repErr)
	}

	if synthRun != nil {
		for _, r := range synthRun.Results {
			sev := "info"
			sum := "synthetic call ok"
			tags := []string{"call", "synthetic", "maintenance"}
			if !r.OK {
				sev = "warning"
				sum = "synthetic call failed"
				tags = append(tags, "alert")
			}
			objType := "synthetic_step"
			objID := r.StepID
			d, _ := json.Marshal(map[string]any{
				"check_run_id":  cr.ID,
				"report_id":     reportID,
				"ok":            r.OK,
				"status":        r.Status,
				"duration_ms":   r.DurationMS,
				"attempt":       r.Attempt,
				"error_type":    r.ErrorType,
				"error_fp":      r.ErrorFP,
				"target_redact": r.TargetRedact,
				"header_redact": r.HeaderRedact,
			})
			_ = s.store.InsertObservation(ctx, pgstore.Observation{
				ObservedAt: time.Now().UTC(),
				Severity:   sev,
				Source:     "call/synthetic",
				Summary:    sum,
				Details:    d,
				ObjectType: &objType,
				ObjectID:   &objID,
				Tags:       tags,
			})
		}
	}

	obsDetails, _ := json.Marshal(map[string]any{
		"check_run_id":         cr.ID,
		"report_id":            reportID,
		"mode":                 mode,
		"qualified":            qualified,
		"preflight_gates":      preflightGates,
		"ops_contract_ok":      pfQualified,
		"drift_unknown":        preflight.Drift.Unknown,
		"drift_match":          preflight.Drift.Match,
		"github_head_short":    preflight.GitHub.HeadSHAShort,
		"upstream_git_short":   preflight.UpstreamVersion.GitSHAShort,
		"real_ok_count":        realOKCount,
		"real_min_ok":          realMinOK,
		"real_window_seconds":  realWindowSec,
		"synthetic_steps":      lenSteps(synthRun),
		"synthetic_ok_pct_min": okPctMin,
		"suggestions":          suggestions,
		"target_redact":        true,
	})
	_ = s.store.InsertObservation(ctx, pgstore.Observation{
		ObservedAt: time.Now().UTC(),
		Severity:   severity,
		Source:     "maintenance",
		Summary:    "maintenance " + summary,
		Details:    obsDetails,
		Tags:       tags,
	})

	s.mu.Lock()
	s.lastMaintenanceAt = time.Now().UTC()
	s.lastMaintenanceQualified = &qualified
	s.lastMaintenanceMode = mode
	s.lastMaintenanceReportID = reportID
	s.mu.Unlock()

	_ = s.store.FinishCheckRun(ctx, cr.ID, &qualified, "finished", &summary)

	// Auto remediation (bounded, kill-switch via actions mode).
	// Off by default; enable explicitly to avoid surprising production writes.
	if !qualified &&
		mode == "synthetic" &&
		synthRun != nil &&
		len(synthRun.Results) > 0 &&
		s.actions != nil &&
		s.ActionsModeStatus().Effective == actions.ModeAuto &&
		envBool("AUTO_SCRIBE_AUTO_REMEDIATE_PG_FORCE", false) {
		timeoutSec := envIntClamp("AUTO_SCRIBE_AUTO_ACTION_TIMEOUT_SECONDS", 25, 5, 120)
		go func() {
			actx, cancel := context.WithTimeout(ctx, time.Duration(timeoutSec)*time.Second)
			defer cancel()

			res, err := s.actions.AutoPlanAndExecute(actx, actions.Request{ActionType: actions.ActionPGRotationForceRecommended})
			if err != nil {
				s.logger.Error("auto remediation failed", "err", err)
				return
			}
			if res == nil {
				return
			}
			if s.store != nil {
				d, _ := json.Marshal(map[string]any{
					"enabled":       true,
					"action_run_id": res.ActionRunID,
					"ok":            res.OK,
					"status":        res.Status,
					"error_type":    res.ErrorType,
					"error_fp":      res.ErrorFP,
					"result":        res.Result,
					"target_redact": true,
				})
				sev := "info"
				summary := "auto remediation"
				tags := []string{"auto_action"}
				if res.Status == "skipped" {
					summary = "auto remediation skipped"
					tags = append(tags, "skip")
				} else if !res.OK {
					sev = "warning"
					tags = append(tags, "alert")
					summary = "auto remediation failed"
				}
				_ = s.store.InsertObservation(actx, pgstore.Observation{
					ObservedAt: time.Now().UTC(),
					Severity:   sev,
					Source:     "actions/auto",
					Summary:    summary,
					Details:    d,
					Tags:       tags,
				})
			}
		}()
	}
}

func lenSteps(run *synthetic.Run) int {
	if run == nil {
		return 0
	}
	return len(run.Results)
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func formatOptionalTime(t *time.Time) *string {
	if t == nil || t.IsZero() {
		return nil
	}
	v := t.UTC().Format(time.RFC3339)
	return &v
}

func buildMaintenanceReportBody(mode string, realTag string, realOKCount int64, realWindowSec int, realMinOK int, synth *synthetic.Run, okPctMin int, suggestions []string, preflight string) string {
	var b strings.Builder
	b.WriteString("# 自动书记：维护验收报告\n\n")
	b.WriteString("- 证据模式: " + mode + "\n")
	b.WriteString("- 真实调用: tag=" + realTag + " ok=" + strconv.FormatInt(realOKCount, 10) + " window=" + strconv.Itoa(realWindowSec) + "s min_ok=" + strconv.Itoa(realMinOK) + "\n")
	if strings.TrimSpace(preflight) != "" {
		b.WriteString("\n## Preflight\n")
		b.WriteString(strings.TrimSpace(preflight) + "\n")
	}
	if synth != nil {
		ok := 0
		for _, r := range synth.Results {
			if r.OK {
				ok++
			}
		}
		pct := 0
		if len(synth.Results) > 0 {
			pct = (ok * 100) / len(synth.Results)
		}
		b.WriteString("- Synthetic: ok=" + strconv.Itoa(ok) + "/" + strconv.Itoa(len(synth.Results)) + " pct=" + strconv.Itoa(pct) + "% min_pct=" + strconv.Itoa(okPctMin) + "%\n")
		b.WriteString("\n## Synthetic 结果\n")
		for _, r := range synth.Results {
			line := "- " + r.StepID + " ok=" + strconv.FormatBool(r.OK) + " status=" + strconv.Itoa(r.Status) + " ms=" + strconv.FormatInt(r.DurationMS, 10)
			if !r.OK {
				line += " err=" + r.ErrorType + " fp=" + r.ErrorFP
			}
			b.WriteString(line + "\n")
		}
	}

	if len(suggestions) > 0 {
		b.WriteString("\n## 建议\n")
		for _, s := range suggestions {
			ss := strings.TrimSpace(s)
			if ss == "" {
				continue
			}
			b.WriteString("- " + ss + "\n")
		}
	}
	b.WriteString("\n> 注：报告不包含任何目标 URL/凭证明文；仅保留分类与指纹用于复现与关联。\n")
	return b.String()
}

func envBool(key string, fallback bool) bool {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv(key)))
	if raw == "" {
		return fallback
	}
	switch raw {
	case "1", "true", "t", "yes", "y", "on":
		return true
	case "0", "false", "f", "no", "n", "off":
		return false
	default:
		return fallback
	}
}

func envIntClamp(key string, fallback int, min int, max int) int {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	if n < min {
		n = min
	}
	if n > max {
		n = max
	}
	return n
}

func (s *Service) selfPingLoop(ctx context.Context) {
	ticker := time.NewTicker(s.selfPingInterval)
	defer ticker.Stop()
	client := &http.Client{Timeout: 10 * time.Second}
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.selfPingURL, nil)
			if err != nil {
				s.mu.Lock()
				s.lastSelfPingErr = err.Error()
				s.mu.Unlock()
				continue
			}
			req.Header.Set("User-Agent", "auto-scribe-self-ping")
			resp, err := client.Do(req)
			now := time.Now().UTC()
			s.mu.Lock()
			s.lastSelfPingAt = now
			if err != nil {
				s.lastSelfPingErr = err.Error()
				s.logger.Warn("self-ping failed", "url", s.selfPingURL, "err", err)
			} else {
				_ = resp.Body.Close()
				s.lastSelfPingErr = ""
			}
			s.mu.Unlock()
		}
	}
}
