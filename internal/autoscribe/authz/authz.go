package authz

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"net/http"
	"os"
	"strings"
)

type Role int

const (
	RoleNone Role = iota
	RoleReadOnly
	RoleOps
	RoleAdmin
)

func (r Role) String() string {
	switch r {
	case RoleReadOnly:
		return "read_only"
	case RoleOps:
		return "ops"
	case RoleAdmin:
		return "admin"
	default:
		return "none"
	}
}

type Actor struct {
	Role    Role   `json:"role"`
	TokenFP string `json:"token_fp,omitempty"`
}

type contextKey string

const actorKey contextKey = "autoscribe_actor"

func ActorFromContext(ctx context.Context) Actor {
	v, ok := ctx.Value(actorKey).(Actor)
	if !ok {
		return Actor{Role: RoleNone}
	}
	return v
}

func tokenFingerprint(token string) string {
	t := strings.TrimSpace(token)
	if t == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(t))
	return hex.EncodeToString(sum[:])[:12]
}

func equalSecret(a, b string) bool {
	aa := []byte(a)
	bb := []byte(b)
	if len(aa) != len(bb) || len(aa) == 0 {
		return false
	}
	return subtle.ConstantTimeCompare(aa, bb) == 1
}

func RequireRole(min Role) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			act := ActorFromContext(r.Context())
			if act.Role == RoleNone {
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			if act.Role < min {
				http.Error(w, "forbidden", http.StatusForbidden)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// WithAuth parses a Bearer token and maps it to a Role.
//
// Env (preferred):
// - AUTO_SCRIBE_READ_ONLY_KEY
// - AUTO_SCRIBE_OPS_KEY
// - AUTO_SCRIBE_ADMIN_KEY
//
// Fallback:
// - ADMIN_KEY (treated as admin for compatibility with existing tooling)
func WithAuth(next http.Handler) http.Handler {
	readOnly := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_READ_ONLY_KEY"))
	ops := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_OPS_KEY"))
	admin := strings.TrimSpace(os.Getenv("AUTO_SCRIBE_ADMIN_KEY"))
	if admin == "" {
		admin = strings.TrimSpace(os.Getenv("ADMIN_KEY"))
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := strings.TrimSpace(r.Header.Get("Authorization"))
		token := strings.TrimSpace(strings.TrimPrefix(h, "Bearer "))
		if token == "" || !strings.HasPrefix(h, "Bearer ") {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		var role Role
		switch {
		case admin != "" && equalSecret(token, admin):
			role = RoleAdmin
		case ops != "" && equalSecret(token, ops):
			role = RoleOps
		case readOnly != "" && equalSecret(token, readOnly):
			role = RoleReadOnly
		default:
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}

		act := Actor{Role: role, TokenFP: tokenFingerprint(token)}
		ctx := context.WithValue(r.Context(), actorKey, act)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
