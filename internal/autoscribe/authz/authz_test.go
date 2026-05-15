package authz

import (
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

func TestWithAuth_MapsRoles(t *testing.T) {
	t.Setenv("AUTO_SCRIBE_READ_ONLY_KEY", "ro")
	t.Setenv("AUTO_SCRIBE_OPS_KEY", "ops")
	t.Setenv("AUTO_SCRIBE_ADMIN_KEY", "admin")

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		act := ActorFromContext(r.Context())
		w.Header().Set("X-Role", act.Role.String())
		w.WriteHeader(http.StatusOK)
	})
	h := WithAuth(next)

	cases := []struct {
		name string
		auth string
		want int
		role string
	}{
		{"missing", "", http.StatusUnauthorized, ""},
		{"bad", "Bearer nope", http.StatusUnauthorized, ""},
		{"ro", "Bearer ro", http.StatusOK, "read_only"},
		{"ops", "Bearer ops", http.StatusOK, "ops"},
		{"admin", "Bearer admin", http.StatusOK, "admin"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/", nil)
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			if rr.Code != tc.want {
				t.Fatalf("status=%d want=%d body=%q", rr.Code, tc.want, rr.Body.String())
			}
			if tc.role != "" && rr.Header().Get("X-Role") != tc.role {
				t.Fatalf("role=%q want=%q", rr.Header().Get("X-Role"), tc.role)
			}
		})
	}
}

func TestWithAuth_FallsBackToAdminKey(t *testing.T) {
	os.Unsetenv("AUTO_SCRIBE_ADMIN_KEY")
	t.Setenv("ADMIN_KEY", "adm")

	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		act := ActorFromContext(r.Context())
		w.Header().Set("X-Role", act.Role.String())
		w.WriteHeader(http.StatusOK)
	})
	h := WithAuth(next)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer adm")
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status=%d want=%d body=%q", rr.Code, http.StatusOK, rr.Body.String())
	}
	if rr.Header().Get("X-Role") != "admin" {
		t.Fatalf("role=%q want=admin", rr.Header().Get("X-Role"))
	}
}

func TestRequireRole_Rejects(t *testing.T) {
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	h := RequireRole(RoleOps)(next)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("status=%d want=%d", rr.Code, http.StatusUnauthorized)
	}
}

