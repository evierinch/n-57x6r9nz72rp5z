package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/handler"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/queue"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/kafkafront"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/service"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/mysqlshadow"
	"github.com/evierinch/ccg-auto-scribe/internal/autoscribe/store/pgstore"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/config"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/httpserver"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/logging"
	"github.com/evierinch/ccg-auto-scribe/internal/platform/postgres"
	platredis "github.com/evierinch/ccg-auto-scribe/internal/platform/redis"
	goredis "github.com/redis/go-redis/v9"
)

func main() {
	os.Exit(run())
}

func run() int {
	cfg := config.FromEnv("ccg-auto-scribe")
	logger := logging.Setup(cfg.ServiceName)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	role := strings.ToLower(strings.TrimSpace(os.Getenv("AUTO_SCRIBE_ROLE")))
	if role != "worker" && role != "controller" {
		role = "controller"
	}

	queueStartErrorType := ""
	mysqlShadowInitErrorType := ""
	kafkaMirrorInitErrorType := ""

	var store *pgstore.Store
	if role != "worker" {
		mainDBURL := strings.TrimSpace(os.Getenv("DATABASE_URL"))
		asDBURL := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_DATABASE_URL"))
		if asDBURL == "" {
			asDBURL = mainDBURL
		}
		if asDBURL != "" {
			pgCfg, err := postgres.FromDatabaseURL(asDBURL)
			if err != nil {
				logger.Error("postgres config invalid", "err", err)
				return 1
			}
			pool, err := postgres.NewPool(ctx, pgCfg)
			if err != nil {
				logger.Error("postgres connect failed", "err", err)
				return 1
			}
			defer pool.Close()

			store = pgstore.New(pool)
			if err := store.EnsureSchema(ctx); err != nil {
				logger.Error("autoscribe schema init failed", "err", err)
				return 1
			}
		}
	}

	var redisClient *goredis.Client
	var taskQueue *queue.RedisQueue
	if rcfg, ok, err := platredis.FromEnvOptionalKey("AUTO_SCRIBE_REDIS_URL"); err != nil {
		logger.Warn("redis config invalid; starting without queue", "err", err)
		queueStartErrorType = classifyStartupError(err)
	} else if ok {
		c, err := platredis.NewClient(rcfg)
		if err != nil {
			logger.Warn("redis connect failed; starting without queue", "err", err)
			queueStartErrorType = classifyStartupError(err)
		} else if err := platredis.Ping(ctx, c); err != nil {
			logger.Warn("redis ping failed; starting without queue", "err", err)
			queueStartErrorType = classifyStartupError(err)
			_ = c.Close()
		} else {
			redisClient = c
			taskQueue = queue.NewRedisQueue(c, queue.Options{})
			defer func() { _ = c.Close() }()
		}
	} else if rcfg, ok, err := platredis.FromEnvOptionalKey("REDIS_URL"); err != nil {
		logger.Warn("redis config invalid; starting without queue", "err", err)
		queueStartErrorType = classifyStartupError(err)
	} else if ok {
		c, err := platredis.NewClient(rcfg)
		if err != nil {
			logger.Warn("redis connect failed; starting without queue", "err", err)
			queueStartErrorType = classifyStartupError(err)
		} else if err := platredis.Ping(ctx, c); err != nil {
			logger.Warn("redis ping failed; starting without queue", "err", err)
			queueStartErrorType = classifyStartupError(err)
			_ = c.Close()
		} else {
			redisClient = c
			taskQueue = queue.NewRedisQueue(c, queue.Options{})
			defer func() { _ = c.Close() }()
		}
	}

	var mysqlShadowStore *mysqlshadow.Store
	if role != "worker" && mysqlShadowEnabled() {
		if mysqlURL := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_MYSQL_URL")); mysqlURL != "" {
			shadow, err := mysqlshadow.NewFromURL(ctx, mysqlURL)
			if err != nil {
				logger.Warn("mysql shadow disabled", "err", err)
				mysqlShadowInitErrorType = classifyStartupError(err)
			} else {
				mysqlShadowStore = shadow
				logger.Info("mysql shadow enabled")
				defer func() { _ = shadow.Close() }()
			}
		}
	}

	var kafkaMirrorStore *kafkafront.Store
	if role != "worker" {
		kafkaMirror, err := kafkafront.NewFromEnv(ctx)
		if err != nil {
			logger.Warn("kafka mirror disabled", "err", err)
			kafkaMirrorInitErrorType = classifyStartupError(err)
		} else if kafkaMirror != nil {
			kafkaMirrorStore = kafkaMirror
			logger.Info("kafka mirror enabled")
			defer func() { _ = kafkaMirror.Close() }()
		}
	}

	deps := service.Deps{
		Logger:                   logger,
		Store:                    store,
		RedisClient:              redisClient,
		Queue:                    taskQueue,
		QueueStartErrorType:      queueStartErrorType,
		MySQLShadowInitErrorType: mysqlShadowInitErrorType,
		KafkaMirrorInitErrorType: kafkaMirrorInitErrorType,
	}
	if mysqlShadowStore != nil {
		deps.MySQLShadow = mysqlShadowStore
	}
	if kafkaMirrorStore != nil {
		deps.KafkaMirror = kafkaMirrorStore
	}
	svc := service.New(deps)
	svc.Start(ctx)

	srv := &http.Server{
		Addr:              cfg.ListenAddr(),
		Handler:           handler.NewRouter(cfg, svc),
		ReadHeaderTimeout: 5 * time.Second,
	}

	logger.Info("starting", "addr", srv.Addr)
	if err := httpserver.Run(ctx, srv); err != nil && !errors.Is(err, http.ErrServerClosed) {
		logger.Error("server stopped with error", "err", err)
		return 1
	}
	return 0
}

func mysqlShadowEnabled() bool {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv("AUTO_SCRIBE_MYSQL_SHADOW_ENABLED")))
	switch raw {
	case "0", "false", "no", "off":
		return false
	default:
		return true
	}
}

func classifyStartupError(err error) string {
	if err == nil {
		return ""
	}
	msg := strings.ToLower(strings.TrimSpace(err.Error()))
	switch {
	case strings.Contains(msg, "certificate signed by unknown authority"), strings.Contains(msg, "tls"):
		return "tls_verify_failed"
	case strings.Contains(msg, "deadline exceeded"), strings.Contains(msg, "timeout"), strings.Contains(msg, "i/o timeout"):
		return "timeout"
	case strings.Contains(msg, "connection refused"), strings.Contains(msg, "no such host"), strings.Contains(msg, "dial tcp"):
		return "connect_failed"
	default:
		return "startup_failed"
	}
}
