package shadowtraffic

import (
	"context"
	"net/http"
	"strings"
)

const (
	HeaderCCGShadowTraffic = "X-CCG-Shadow-Traffic"
)

type ctxKey struct{}

func IsShadowTraffic(ctx context.Context) bool {
	v, ok := ctx.Value(ctxKey{}).(bool)
	return ok && v
}

func WithShadowTraffic(ctx context.Context) context.Context {
	return context.WithValue(ctx, ctxKey{}, true)
}

func Middleware(globalDryRun bool) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			shadow := globalDryRun || isShadowTrafficRequest(r)
			if shadow {
				r = r.WithContext(WithShadowTraffic(r.Context()))
			}
			next.ServeHTTP(w, r)
		})
	}
}

func isShadowTrafficRequest(r *http.Request) bool {
	if truthy(r.Header.Get(HeaderCCGShadowTraffic)) {
		return true
	}
	if truthy(r.Header.Get("X-Shadow-Traffic")) {
		return true
	}
	if truthy(r.Header.Get("X-Is-Shadow-Traffic")) {
		return true
	}
	if truthy(r.Header.Get("IS_SHADOW_TRAFFIC")) {
		return true
	}
	if truthy(r.URL.Query().Get("dry_run")) {
		return true
	}
	return false
}

func truthy(raw string) bool {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch v {
	case "1", "true", "yes", "y", "on":
		return true
	default:
		return false
	}
}
