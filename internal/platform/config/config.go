package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

type Config struct {
	ServiceName string
	Host        string
	Port        int
	DryRun      bool
}

func FromEnv(serviceName string) Config {
	host := strings.TrimSpace(os.Getenv("HOST"))
	if host == "" {
		host = "0.0.0.0"
	}

	port := 3000
	if raw := strings.TrimSpace(os.Getenv("PORT")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 65535 {
			port = n
		}
	}

	dryRun := parseBoolEnv("DRY_RUN") || parseBoolEnv("IS_SHADOW_TRAFFIC")

	return Config{
		ServiceName: serviceName,
		Host:        host,
		Port:        port,
		DryRun:      dryRun,
	}
}

func (c Config) ListenAddr() string {
	return fmt.Sprintf("%s:%d", c.Host, c.Port)
}

func parseBoolEnv(name string) bool {
	raw := strings.ToLower(strings.TrimSpace(os.Getenv(name)))
	switch raw {
	case "1", "true", "yes", "y", "on":
		return true
	default:
		return false
	}
}
