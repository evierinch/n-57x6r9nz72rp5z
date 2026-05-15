package redis

import (
	"errors"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	URL          string
	DialTimeout  time.Duration
	ReadTimeout  time.Duration
	WriteTimeout time.Duration

	// Pool knobs (defaults are intentionally conservative to avoid exhausting
	// managed Redis/Valkey max clients when running many small instances).
	//
	// NOTE: go-redis may allocate connections in excess of PoolSize unless
	// MaxActiveConns is set. We default MaxActiveConns to PoolSize unless
	// explicitly overridden.
	PoolSize       *int
	PoolTimeout    *time.Duration
	MinIdleConns   *int
	MaxActiveConns *int
}

func FromEnv() (Config, error) {
	return FromEnvKey("REDIS_URL")
}

func FromEnvKey(envKey string) (Config, error) {
	url := strings.TrimSpace(os.Getenv(envKey))
	if url == "" {
		return Config{}, errors.New(envKey + " is required")
	}

	prefix := envKeyToPrefix(envKey)
	isFallback := strings.Contains(prefix, "FALLBACK")

	defaultPoolSize := 3
	defaultMinIdle := 1
	if isFallback {
		defaultPoolSize = 1
		defaultMinIdle = 0
	}

	cfg := Config{
		URL:          url,
		DialTimeout:  3 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,

		PoolSize:     ptrInt(defaultPoolSize),
		MinIdleConns: ptrInt(defaultMinIdle),
	}

	if v, ok := parseOptionalIntEnv(prefix+"_POOL_SIZE", 0, 1000); ok {
		cfg.PoolSize = ptrInt(v)
	}
	if v, ok := parseOptionalIntEnv(prefix+"_MIN_IDLE_CONNS", 0, 1000); ok {
		cfg.MinIdleConns = ptrInt(v)
	}
	if v, ok := parseOptionalIntEnv(prefix+"_MAX_ACTIVE_CONNS", 0, 1000); ok {
		cfg.MaxActiveConns = ptrInt(v)
	}
	if v, ok := parseOptionalIntEnv(prefix+"_POOL_TIMEOUT_MS", 0, 600_000); ok {
		d := time.Duration(v) * time.Millisecond
		cfg.PoolTimeout = &d
	}

	// Enforce a strict connection budget by default: go-redis may allocate
	// connections beyond PoolSize unless MaxActiveConns is set.
	if cfg.MaxActiveConns == nil && cfg.PoolSize != nil {
		cfg.MaxActiveConns = ptrInt(*cfg.PoolSize)
	}

	// Keep MinIdleConns within budget when PoolSize is explicit and non-zero.
	if cfg.PoolSize != nil && cfg.MinIdleConns != nil && *cfg.PoolSize > 0 && *cfg.MinIdleConns > *cfg.PoolSize {
		cfg.MinIdleConns = ptrInt(*cfg.PoolSize)
	}

	return cfg, nil
}

func FromEnvOptionalKey(envKey string) (Config, bool, error) {
	url := strings.TrimSpace(os.Getenv(envKey))
	if url == "" {
		return Config{}, false, nil
	}
	cfg, err := FromEnvKey(envKey)
	if err != nil {
		return Config{}, false, err
	}
	return cfg, true, nil
}

type RawGetter interface {
	GetRaw(key string) (string, bool)
}

// ApplyPoolOverridesFromCluster applies pool-related overrides from cluster settings.
//
// Keys:
// - <prefix>_POOL_SIZE
// - <prefix>_MIN_IDLE_CONNS
// - <prefix>_MAX_ACTIVE_CONNS
// - <prefix>_POOL_TIMEOUT_MS
//
// If POOL_SIZE is overridden but MAX_ACTIVE_CONNS is not, MAX_ACTIVE_CONNS is
// set to POOL_SIZE (strict budget; if POOL_SIZE=0 then MAX_ACTIVE_CONNS=0 which
// means unlimited in go-redis).
func ApplyPoolOverridesFromCluster(cfg *Config, cluster RawGetter, prefix string) {
	if cfg == nil || cluster == nil {
		return
	}

	pfx := strings.TrimSpace(prefix)
	if pfx == "" {
		return
	}

	poolSizeKey := pfx + "_POOL_SIZE"
	minIdleKey := pfx + "_MIN_IDLE_CONNS"
	maxActiveKey := pfx + "_MAX_ACTIVE_CONNS"
	poolTimeoutKey := pfx + "_POOL_TIMEOUT_MS"

	poolSizeOverridden := false
	maxActiveOverridden := false

	if raw, ok := cluster.GetRaw(poolSizeKey); ok {
		if v, ok := parseOptionalIntRaw(raw, 0, 1000); ok {
			cfg.PoolSize = ptrInt(v)
			poolSizeOverridden = true
		}
	}
	if raw, ok := cluster.GetRaw(minIdleKey); ok {
		if v, ok := parseOptionalIntRaw(raw, 0, 1000); ok {
			cfg.MinIdleConns = ptrInt(v)
		}
	}
	if raw, ok := cluster.GetRaw(maxActiveKey); ok {
		if v, ok := parseOptionalIntRaw(raw, 0, 1000); ok {
			cfg.MaxActiveConns = ptrInt(v)
			maxActiveOverridden = true
		}
	}
	if raw, ok := cluster.GetRaw(poolTimeoutKey); ok {
		if v, ok := parseOptionalIntRaw(raw, 0, 600_000); ok {
			d := time.Duration(v) * time.Millisecond
			cfg.PoolTimeout = &d
		}
	}

	if poolSizeOverridden && !maxActiveOverridden && cfg.PoolSize != nil {
		cfg.MaxActiveConns = ptrInt(*cfg.PoolSize)
	}

	if cfg.PoolSize != nil && cfg.MinIdleConns != nil && *cfg.PoolSize > 0 && *cfg.MinIdleConns > *cfg.PoolSize {
		cfg.MinIdleConns = ptrInt(*cfg.PoolSize)
	}
}

func envKeyToPrefix(envKey string) string {
	key := strings.TrimSpace(envKey)
	if key == "" {
		return ""
	}
	if strings.HasSuffix(key, "_URL") {
		return strings.TrimSuffix(key, "_URL")
	}
	return key
}

func ptrInt(v int) *int {
	return &v
}

func parseOptionalIntEnv(key string, min, max int) (int, bool) {
	raw := strings.TrimSpace(os.Getenv(key))
	return parseOptionalIntRaw(raw, min, max)
}

func parseOptionalIntRaw(raw string, min, max int) (int, bool) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return 0, false
	}
	n64, err := strconv.ParseInt(v, 10, 32)
	if err != nil {
		return 0, false
	}
	n := int(n64)
	if n < min {
		n = min
	}
	if n > max {
		n = max
	}
	return n, true
}
