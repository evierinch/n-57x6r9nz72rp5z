package instanceid

import (
	"crypto/rand"
	"encoding/hex"
	"os"
	"strings"
	"sync"
)

var (
	once sync.Once
	id   string
)

func Get() string {
	once.Do(func() {
		id = compute()
	})
	return id
}

func compute() string {
	if v := strings.TrimSpace(os.Getenv("RENDER_INSTANCE_ID")); v != "" {
		return v
	}
	if v := strings.TrimSpace(os.Getenv("INSTANCE_ID")); v != "" {
		return v
	}
	if h, err := os.Hostname(); err == nil {
		if v := strings.TrimSpace(h); v != "" {
			return v
		}
	}
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
