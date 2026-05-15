package postgres

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	DatabaseURL       string
	MaxConns          int32
	MinConns          int32
	MaxConnLifetime   time.Duration
	MaxConnIdleTime   time.Duration
	HealthCheckPeriod time.Duration
	ConnectTimeout    time.Duration
	DialNetwork       string
}

func FromEnv() (Config, error) {
	url := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	return FromDatabaseURL(url)
}

func FromDatabaseURL(url string) (Config, error) {
	url = strings.TrimSpace(url)
	if url == "" {
		return Config{}, errors.New("database URL is required")
	}

	maxConns := parseInt32Env("PG_MAX_CONNS", 8, 1, 64)
	minConns := parseInt32Env("PG_MIN_CONNS", 0, 0, maxConns)

	return Config{
		DatabaseURL:       url,
		MaxConns:          maxConns,
		MinConns:          minConns,
		MaxConnLifetime:   parseSecondsEnv("PG_MAX_CONN_LIFETIME_SECONDS", 25*time.Minute, 30*time.Second, 6*time.Hour),
		MaxConnIdleTime:   parseSecondsEnv("PG_MAX_CONN_IDLE_SECONDS", 5*time.Minute, 10*time.Second, 2*time.Hour),
		HealthCheckPeriod: parseSecondsEnv("PG_HEALTH_CHECK_PERIOD_SECONDS", 30*time.Second, 5*time.Second, 5*time.Minute),
		ConnectTimeout:    parseSecondsEnv("PG_CONNECT_TIMEOUT_SECONDS", 5*time.Second, 1*time.Second, 60*time.Second),
		DialNetwork:       parseDialNetworkEnv("PG_DIAL_NETWORK"),
	}, nil
}

func parseInt32Env(name string, fallback, min, max int32) int32 {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	n, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		return fallback
	}
	v := int32(n)
	if v < min || v > max {
		return fallback
	}
	return v
}

func parseSecondsEnv(name string, fallback, min, max time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	sec, err := strconv.Atoi(raw)
	if err != nil {
		return fallback
	}
	d := time.Duration(sec) * time.Second
	if d < min || d > max {
		return fallback
	}
	return d
}

func parseDialNetworkEnv(name string) string {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv(name)))
	switch raw {
	case "", "tcp":
		return ""
	case "tcp4", "ipv4":
		return "tcp4"
	case "tcp6", "ipv6":
		return "tcp6"
	default:
		return ""
	}
}
