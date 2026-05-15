package collector

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"
)

type oauthCredentialSummary struct {
	Status           string     `json:"status"`
	ExpiresAt        *time.Time `json:"expires_at"`
	LastErrorCode    *string    `json:"last_error_code"`
	UsageFiveHour    *float64   `json:"usage_five_hour"`
	UsageSevenDay    *float64   `json:"usage_seven_day"`
	UsageResetsAt    *time.Time `json:"usage_resets_at"`
	Email            *string    `json:"email"`
	Label            *string    `json:"label"`
	SubscriptionType *string    `json:"subscription_type"`
}

type oauthListResp struct {
	Count       int                      `json:"count"`
	Credentials []oauthCredentialSummary `json:"credentials"`
	Exported    bool                     `json:"exported"`
}

type OAuthOverview struct {
	Configured bool `json:"configured"`

	Total        int            `json:"total,omitempty"`
	Active       int            `json:"active,omitempty"`
	Available    int            `json:"available,omitempty"`
	Unique       int            `json:"unique,omitempty"`
	UniqueDead   int            `json:"unique_dead,omitempty"`
	AvailableGap int            `json:"available_gap,omitempty"`
	Status       map[string]int `json:"status,omitempty"`

	ExpiredCount     int `json:"expired_count,omitempty"`
	DeadishCount     int `json:"deadish_count,omitempty"`
	InvalidGrantDead int `json:"invalid_grant_dead,omitempty"`
	AnomalyCount     int `json:"anomaly_count,omitempty"`
	ExhaustedCount   int `json:"exhausted_count,omitempty"`
	CooldownCount    int `json:"cooldown_count,omitempty"`
	Window7h1h       int `json:"window_7h_1h,omitempty"`
	Window30m        int `json:"window_30m,omitempty"`

	ExpiryWindowsHours []int          `json:"expiry_windows_hours,omitempty"`
	ExpiringSoon       map[string]int `json:"expiring_soon,omitempty"`

	ProtectionRecommended bool     `json:"protection_recommended"`
	ProtectionReasons     []string `json:"protection_reasons,omitempty"`

	RunbookMarkdown string `json:"runbook_markdown,omitempty"`

	TargetRedact     bool `json:"target_redact"`
	CredentialRedact bool `json:"credential_redact"`
}

type OAuthPoolCollector struct {
	client *http.Client
}

func NewOAuthPoolCollector() *OAuthPoolCollector {
	timeoutMS := envIntClamp("AUTO_SCRIBE_OAUTH_POOL_TIMEOUT_MS", 5000, 100, 60000)
	return &OAuthPoolCollector{
		client: &http.Client{Timeout: time.Duration(timeoutMS) * time.Millisecond},
	}
}

func (c *OAuthPoolCollector) Name() string { return "oauth_pool" }

func (c *OAuthPoolCollector) Collect(ctx context.Context) ([]Observation, error) {
	baseURL := strings.TrimRight(getenv("AUTO_SCRIBE_UPSTREAM_OPS_BASE_URL"), "/")
	secret := getenv("AUTO_SCRIBE_UPSTREAM_MAX_POOL_SECRET")
	if secret == "" {
		secret = getenv("AUTO_SCRIBE_UPSTREAM_POOL_SECRET")
	}

	if baseURL == "" || secret == "" {
		overview := OAuthOverview{
			Configured:            false,
			ProtectionRecommended: false,
			TargetRedact:          true,
			CredentialRedact:      true,
		}
		details, _ := json.Marshal(overview)
		return []Observation{{
			Severity: "info",
			Source:   "credentials/oauth_overview",
			Summary:  "oauth credentials overview",
			Details:  details,
			Tags:     []string{"credentials"},
		}}, nil
	}

	client := c.client
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}

	start := time.Now()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/ops/max-pool/oauth", nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+secret)
	req.Header.Set("Accept", "application/json")

	resp, err := client.Do(req)
	dur := time.Since(start)
	if err != nil {
		return []Observation{oauthFetchObs(dur, 0, false, err)}, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return []Observation{oauthFetchObs(dur, resp.StatusCode, false, ErrBadStatus)}, ErrBadStatus
	}

	var out oauthListResp
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return []Observation{oauthFetchObs(dur, resp.StatusCode, false, errors.New("decode_failed"))}, err
	}

	overview := buildOAuthOverview(out.Credentials)
	overview.Configured = true
	overview.TargetRedact = true
	overview.CredentialRedact = true
	overview.RunbookMarkdown = buildOAuthManualRunbook(overview)
	overviewJSON, _ := json.Marshal(overview)

	obs := []Observation{{
		Severity: "info",
		Source:   "credentials/oauth_overview",
		Summary:  "oauth credentials overview",
		Details:  overviewJSON,
		Tags:     []string{"credentials"},
	}}

	if overview.ProtectionRecommended {
		alertDetails, _ := json.Marshal(map[string]any{
			"reasons":           overview.ProtectionReasons,
			"snapshot":          map[string]any{"total": overview.Total, "active": overview.Active, "available": overview.Available, "unique": overview.Unique, "unique_dead": overview.UniqueDead, "available_gap": overview.AvailableGap, "anomaly": overview.AnomalyCount, "deadish": overview.DeadishCount, "invalid_grant_dead": overview.InvalidGrantDead},
			"credential_redact": true,
			"target_redact":     true,
		})
		obs = append(obs, Observation{
			Severity: "warning",
			Source:   "credentials/oauth_alert",
			Summary:  "oauth credentials need manual attention",
			Details:  alertDetails,
			Tags:     []string{"credentials", "alert"},
		})
	}

	if overview.AvailableGap > 0 || overview.InvalidGrantDead > 0 {
		candidateDetails, _ := json.Marshal(map[string]any{
			"candidate_type":    "oauth_pool_incident",
			"summary":           "oauth pool anomaly candidate",
			"snapshot":          map[string]any{"total": overview.Total, "available": overview.Available, "unique": overview.Unique, "unique_dead": overview.UniqueDead, "available_gap": overview.AvailableGap, "deadish": overview.DeadishCount, "invalid_grant_dead": overview.InvalidGrantDead, "window_7h_1h": overview.Window7h1h, "window_30m": overview.Window30m},
			"reasons":           overview.ProtectionReasons,
			"credential_redact": true,
			"target_redact":     true,
		})
		obs = append(obs, Observation{
			Severity: "warning",
			Source:   "incident/oauth_pool_candidate",
			Summary:  "oauth pool incident candidate",
			Details:  candidateDetails,
			Tags:     []string{"incident", "credentials", "alert"},
		})
	}

	return obs, nil
}

func oauthFetchObs(dur time.Duration, status int, ok bool, err error) Observation {
	sev := "info"
	sum := "oauth pool fetch ok"
	tags := []string{"credentials"}
	if !ok || err != nil {
		sev = "warning"
		sum = "oauth pool fetch failed"
		tags = append(tags, "alert")
	}
	details, _ := json.Marshal(map[string]any{
		"configured":        true,
		"ok":                ok,
		"status":            status,
		"duration_ms":       dur.Milliseconds(),
		"error_type":        ClassifyError(err),
		"error_fp":          fpIfErr(err),
		"target_redact":     true,
		"credential_redact": true,
	})
	return Observation{
		Severity: sev,
		Source:   "credentials/oauth_overview",
		Summary:  sum,
		Details:  details,
		Tags:     tags,
	}
}

func oauthOwnerKey(it oauthCredentialSummary) string {
	email := strings.ToLower(strings.TrimSpace(ptrString(it.Email)))
	if email == "" {
		email = extractEmailFromText(ptrString(it.Label))
	}
	if email != "" {
		return email
	}
	sub := strings.ToLower(strings.TrimSpace(ptrString(it.SubscriptionType)))
	resetBucket := ""
	if it.UsageResetsAt != nil {
		resetBucket = strconv.FormatInt(it.UsageResetsAt.UTC().Unix()/300, 10)
	}
	u7 := 0.0
	if it.UsageSevenDay != nil {
		u7 = *it.UsageSevenDay
	}
	u5 := 0.0
	if it.UsageFiveHour != nil {
		u5 = *it.UsageFiveHour
	}
	return "heur:" + sub + "|" + resetBucket + "|" + strconv.FormatFloat(u7, 'f', 4, 64) + "|" + strconv.FormatFloat(u5, 'f', 4, 64)
}

func extractEmailFromText(text string) string {
	s := strings.ToLower(strings.TrimSpace(text))
	if s == "" {
		return ""
	}
	for _, field := range strings.FieldsFunc(s, func(r rune) bool {
		return r == ' ' || r == ',' || r == ';' || r == '(' || r == ')' || r == '<' || r == '>'
	}) {
		if strings.Contains(field, "@") && strings.Contains(field, ".") {
			return strings.TrimSpace(field)
		}
	}
	return ""
}

func oauthDeadline(it oauthCredentialSummary) *time.Time {
	if it.UsageResetsAt != nil {
		return it.UsageResetsAt
	}
	return it.ExpiresAt
}

func buildOAuthOverview(creds []oauthCredentialSummary) OAuthOverview {
	now := time.Now()
	total := len(creds)
	byStatus := map[string]int{}
	active := 0
	available := 0
	unique := 0
	uniqueDead := 0
	availableGap := 0
	expired := 0
	deadish := 0
	invalidGrantDead := 0
	anomaly := 0
	exhausted := 0
	cooldown := 0
	window7h1h := 0
	window30m := 0

	windows := parseExpiryWindowsHours()
	expSoon := map[string]int{}
	for _, h := range windows {
		expSoon[strconv.Itoa(h)] = 0
	}

	uniqueGroups := map[string]struct{}{}
	deadGroups := map[string]struct{}{}
	for _, it := range creds {
		stLower := strings.ToLower(strings.TrimSpace(it.Status))
		if stLower == "" {
			stLower = "unknown"
		}
		byStatus[stLower]++
		if stLower == "active" {
			active++
		}
		uniqueGroups[oauthOwnerKey(it)] = struct{}{}
		code := strings.TrimSpace(ptrString(it.LastErrorCode))
		deadFlag := oauthIsDeadish(stLower, code)
		if deadFlag {
			deadish++
			deadGroups[oauthOwnerKey(it)] = struct{}{}
			if oauthIsInvalidGrant(code) {
				invalidGrantDead++
			}
		}
		if oauthHasAnomaly(stLower, code) {
			anomaly++
		}
		cooldownLike := stLower == "cooldown" || usageIsFull(it.UsageFiveHour)
		if cooldownLike {
			cooldown++
		}
		exhaustedLike := usageIsFull(it.UsageSevenDay)
		if exhaustedLike {
			exhausted++
		}

		if !deadFlag && !cooldownLike && !exhaustedLike {
			available++
			if d := oauthDeadline(it); d != nil {
				left := d.Sub(now)
				if left > 0 && left <= 30*time.Minute {
					window30m++
				} else if left > time.Hour && left <= 7*time.Hour {
					window7h1h++
				}
			}
		}

		if it.ExpiresAt != nil {
			left := it.ExpiresAt.Sub(now)
			if left <= 0 {
				expired++
			} else {
				for _, h := range windows {
					if left <= time.Duration(h)*time.Hour {
						expSoon[strconv.Itoa(h)]++
					}
				}
			}
		}
	}

	unique = len(uniqueGroups)
	uniqueDead = len(deadGroups)
	if available < unique {
		availableGap = unique - available
	}
	reasons := []string{}
	if deadish > 0 {
		reasons = append(reasons, "deadish_credentials_present")
	}
	if availableGap > 0 {
		reasons = append(reasons, "oauth_available_below_unique")
	}
	if invalidGrantDead > 0 {
		reasons = append(reasons, "invalid_grant_dead_present")
	}
	if anomaly > 0 {
		reasons = append(reasons, "anomaly_credentials_present")
	}
	if expired > 0 {
		reasons = append(reasons, "credentials_expired")
	}
	if minWindowCount(expSoon, windows) > 0 {
		reasons = append(reasons, "credentials_expiring_soon")
	}

	return OAuthOverview{
		Total:                 total,
		Active:                active,
		Available:             available,
		Unique:                unique,
		UniqueDead:            uniqueDead,
		AvailableGap:          availableGap,
		Status:                byStatus,
		ExpiredCount:          expired,
		DeadishCount:          deadish,
		InvalidGrantDead:      invalidGrantDead,
		AnomalyCount:          anomaly,
		ExhaustedCount:        exhausted,
		CooldownCount:         cooldown,
		Window7h1h:            window7h1h,
		Window30m:             window30m,
		ExpiryWindowsHours:    windows,
		ExpiringSoon:          expSoon,
		ProtectionRecommended: len(reasons) > 0,
		ProtectionReasons:     reasons,
	}
}

func parseExpiryWindowsHours() []int {
	raw := getenv("AUTO_SCRIBE_OAUTH_EXPIRY_WINDOWS_HOURS")
	if raw == "" {
		return []int{168, 72, 24}
	}
	parts := strings.Split(raw, ",")
	out := make([]int, 0, len(parts))
	seen := map[int]bool{}
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		n, err := strconv.Atoi(p)
		if err != nil {
			continue
		}
		if n < 1 {
			continue
		}
		if n > 365*24 {
			n = 365 * 24
		}
		if seen[n] {
			continue
		}
		seen[n] = true
		out = append(out, n)
	}
	if len(out) == 0 {
		out = []int{168, 72, 24}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] > out[j] })
	return out
}

func minWindowCount(m map[string]int, windows []int) int {
	if len(windows) == 0 {
		return 0
	}
	min := windows[len(windows)-1]
	if v, ok := m[strconv.Itoa(min)]; ok {
		return v
	}
	return 0
}

func ptrString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func oauthIsInvalidGrant(lastCode string) bool {
	code := strings.TrimSpace(lastCode)
	if code == "" {
		return false
	}
	return strings.Contains(strings.ToUpper(code), "INVALID_GRANT")
}

func oauthIsDeadish(statusLower string, lastCode string) bool {
	hasErr := strings.TrimSpace(lastCode) != ""
	if statusLower == "dead" {
		return true
	}
	if oauthIsInvalidGrant(lastCode) {
		return true
	}
	if statusLower == "expired" && hasErr {
		return true
	}
	return false
}

func oauthHasAnomaly(statusLower string, lastCode string) bool {
	if statusLower == "dead" || statusLower == "expired" {
		return false
	}
	code := strings.TrimSpace(lastCode)
	if code == "" {
		return false
	}
	if oauthIsInvalidGrant(code) {
		return false
	}
	return true
}

func usageIsFull(v *float64) bool {
	if v == nil {
		return false
	}
	n := *v
	if !isFinite(n) {
		return false
	}
	if n <= 1 {
		return n >= 0.999
	}
	return n >= 99.9
}

func isFinite(v float64) bool {
	return !((v != v) || (v > 1e308) || (v < -1e308))
}

func buildOAuthManualRunbook(ov OAuthOverview) string {
	if !ov.Configured {
		return ""
	}
	var b strings.Builder
	b.WriteString("# OAuth 凭证手工处理 Runbook（自动书记生成）\n\n")
	b.WriteString("## 触发原因\n")
	if len(ov.ProtectionReasons) == 0 {
		b.WriteString("- （无）\n")
	} else {
		for _, r := range ov.ProtectionReasons {
			b.WriteString("- " + r + "\n")
		}
	}
	b.WriteString("\n## 安全要求\n")
	b.WriteString("- 不导出/不记录任何明文 refresh_token\n")
	b.WriteString("- 仅通过既定的“种子库/人工流程”处理凭证\n")
	b.WriteString("\n## 快速检查\n")
	b.WriteString("- 统计：total=" + strconv.Itoa(ov.Total) + " active=" + strconv.Itoa(ov.Active) + " anomaly=" + strconv.Itoa(ov.AnomalyCount) + " deadish=" + strconv.Itoa(ov.DeadishCount) + "\n")
	b.WriteString("\n## 建议步骤（占位符，按你们的人工流程执行）\n")
	b.WriteString("1. 在上游运维界面查看 OAuth 池状态（只看统计与错误码，不导出明文）。\n")
	b.WriteString("2. 对 deadish/anomaly 进行人工定位：确认是否需要重新导入/替换凭证。\n")
	b.WriteString("3. 完成人工处理后，在自动书记调用“人工确认”接口记录确认时间。\n")
	return b.String()
}
