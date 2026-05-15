package neon

import (
	"sort"
	"strings"
	"time"
)

type SlotState string

const (
	SlotStateActive    SlotState = "active"
	SlotStateStandby   SlotState = "standby"
	SlotStateCold      SlotState = "cold"
	SlotStateCooldown  SlotState = "cooldown"
	SlotStateExhausted SlotState = "exhausted"
)

type SlotUsage struct {
	Slot string `json:"slot"`

	Configured bool `json:"configured"`

	ActiveTimeSeconds *int64   `json:"active_time_seconds,omitempty"`
	BudgetSeconds     *int64   `json:"budget_seconds,omitempty"`
	TimeLeftSeconds   *int64   `json:"time_left_seconds,omitempty"`
	Ratio             *float64 `json:"ratio,omitempty"`

	QuotaResetAt *string `json:"quota_reset_at,omitempty"`

	State       SlotState `json:"state"`
	StateReason string    `json:"state_reason,omitempty"`

	IsActive  bool `json:"is_active"`
	IsStandby bool `json:"is_standby"`

	ProbeAllowed bool `json:"probe_allowed"`
}

type PoolDecision struct {
	Configured bool `json:"configured"`

	Now string `json:"now"`

	ActiveSlot  string `json:"active_slot,omitempty"`
	StandbySlot string `json:"standby_slot,omitempty"`

	RotateNeeded bool     `json:"rotate_needed"`
	ReasonCodes  []string `json:"reason_codes,omitempty"`

	SuggestedTarget   string `json:"suggested_target,omitempty"`
	SuggestedFallback string `json:"suggested_fallback,omitempty"`

	Slots []SlotUsage `json:"slots"`
}

type UsageInput struct {
	ActiveTimeSeconds int64
	QuotaResetAt      string
}

type DecisionInput struct {
	Now time.Time

	// Slots is the configured pool (typically N=3).
	Slots []string

	// ActiveSlot is the current upstream write slot (pg1..pg5).
	ActiveSlot string

	// LastActiveSlot/At reflect upstream's last active slot info (for cooldown).
	LastActiveSlot string
	LastActiveAt   *time.Time

	// BudgetSeconds is the Neon budget in seconds (active_time is in seconds).
	BudgetSeconds int64

	// RotateTimeLeftThresholdSeconds triggers rotation when time_left <= threshold.
	RotateTimeLeftThresholdSeconds int64

	// FallbackRotateAfterSeconds triggers rotation when evidence is missing,
	// and the active slot has been active longer than this duration.
	FallbackRotateAfterSeconds int64

	// CooldownSeconds marks the most recently-active non-current slot as cooldown.
	CooldownSeconds int64

	UsageBySlot map[string]UsageInput
}

func ComputePoolDecision(in DecisionInput) PoolDecision {
	now := in.Now.UTC()
	active := strings.ToLower(strings.TrimSpace(in.ActiveSlot))
	lastActiveSlot := strings.ToLower(strings.TrimSpace(in.LastActiveSlot))

	slots := normalizeSlots(in.Slots)
	usageBySlot := map[string]UsageInput{}
	for k, v := range in.UsageBySlot {
		usageBySlot[strings.ToLower(strings.TrimSpace(k))] = v
	}

	rotateNeeded := false
	reasons := []string{}

	activeTimeLeft := (*int64)(nil)
	if u, ok := usageBySlot[active]; ok && in.BudgetSeconds > 0 {
		left := in.BudgetSeconds - u.ActiveTimeSeconds
		activeTimeLeft = &left
		if left <= in.RotateTimeLeftThresholdSeconds && in.RotateTimeLeftThresholdSeconds > 0 {
			rotateNeeded = true
			reasons = append(reasons, "time_left_below_threshold")
		}
		if left <= 0 {
			rotateNeeded = true
			reasons = append(reasons, "active_exhausted")
		}
	}

	if activeTimeLeft == nil {
		if in.FallbackRotateAfterSeconds > 0 && in.LastActiveAt != nil && !in.LastActiveAt.IsZero() {
			age := now.Sub(in.LastActiveAt.UTC()).Seconds()
			if age >= float64(in.FallbackRotateAfterSeconds) {
				rotateNeeded = true
				reasons = append(reasons, "fallback_age_trigger")
			}
		} else {
			reasons = append(reasons, "insufficient_evidence")
		}
	}

	standby := ""
	target := ""
	fallback := ""

	if rotateNeeded {
		target, fallback = pickTargets(now, slots, active, usageBySlot, in.BudgetSeconds, lastActiveSlot, in.LastActiveAt, in.CooldownSeconds)
		standby = target
	}

	outSlots := make([]SlotUsage, 0, len(slots))
	for _, slot := range slots {
		u, ok := usageBySlot[slot]

		configured := ok
		var activeTime *int64
		var budget *int64
		var left *int64
		var ratio *float64
		var resetAt *string

		exhausted := false
		if configured {
			v := u.ActiveTimeSeconds
			activeTime = &v
			if strings.TrimSpace(u.QuotaResetAt) != "" {
				tmp := strings.TrimSpace(u.QuotaResetAt)
				resetAt = &tmp
			}
			if in.BudgetSeconds > 0 {
				b := in.BudgetSeconds
				budget = &b
				l := in.BudgetSeconds - u.ActiveTimeSeconds
				left = &l
				r := float64(u.ActiveTimeSeconds) / float64(in.BudgetSeconds)
				ratio = &r
				if l <= 0 {
					exhausted = true
				}
			}
		}

		isActive := slot == active && active != ""
		isStandby := slot == standby && standby != ""

		inCooldown := false
		if !isActive && !isStandby && in.CooldownSeconds > 0 && lastActiveSlot != "" && slot == lastActiveSlot && in.LastActiveAt != nil && !in.LastActiveAt.IsZero() {
			if now.Sub(in.LastActiveAt.UTC()) < time.Duration(in.CooldownSeconds)*time.Second {
				inCooldown = true
			}
		}

		state := SlotStateCold
		reason := ""
		switch {
		case exhausted:
			state = SlotStateExhausted
			reason = "budget_exhausted"
		case isActive:
			state = SlotStateActive
		case isStandby:
			state = SlotStateStandby
		case inCooldown:
			state = SlotStateCooldown
			reason = "cooldown_window"
		}

		probeAllowed := state == SlotStateActive || state == SlotStateStandby
		outSlots = append(outSlots, SlotUsage{
			Slot:              slot,
			Configured:        configured,
			ActiveTimeSeconds: activeTime,
			BudgetSeconds:     budget,
			TimeLeftSeconds:   left,
			Ratio:             ratio,
			QuotaResetAt:      resetAt,
			State:             state,
			StateReason:       reason,
			IsActive:          isActive,
			IsStandby:         isStandby,
			ProbeAllowed:      probeAllowed,
		})
	}

	sort.SliceStable(outSlots, func(i, j int) bool {
		if outSlots[i].IsActive != outSlots[j].IsActive {
			return outSlots[i].IsActive
		}
		if outSlots[i].IsStandby != outSlots[j].IsStandby {
			return outSlots[i].IsStandby
		}
		return outSlots[i].Slot < outSlots[j].Slot
	})

	return PoolDecision{
		Configured:        len(slots) > 0,
		Now:               now.Format(time.RFC3339),
		ActiveSlot:        active,
		StandbySlot:       standby,
		RotateNeeded:      rotateNeeded,
		ReasonCodes:       uniqueSorted(reasons),
		SuggestedTarget:   target,
		SuggestedFallback: fallback,
		Slots:             outSlots,
	}
}

func normalizeSlots(in []string) []string {
	out := make([]string, 0, len(in))
	seen := map[string]bool{}
	for _, raw := range in {
		s := strings.ToLower(strings.TrimSpace(raw))
		if s == "" {
			continue
		}
		if seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

func pickTargets(now time.Time, slots []string, active string, usageBySlot map[string]UsageInput, budgetSeconds int64, lastActiveSlot string, lastActiveAt *time.Time, cooldownSeconds int64) (target string, fallback string) {
	eligible := make([]string, 0, len(slots))
	for _, s := range slots {
		if s == "" || s == active {
			continue
		}
		eligible = append(eligible, s)
	}
	if len(eligible) == 0 {
		return "", ""
	}

	type cand struct {
		slot     string
		known    bool
		left     int64
		exhaust  bool
		cooldown bool
	}
	cands := make([]cand, 0, len(eligible))
	now = now.UTC()
	for _, s := range eligible {
		u, ok := usageBySlot[s]
		left := int64(0)
		exhaust := false
		if ok && budgetSeconds > 0 {
			left = budgetSeconds - u.ActiveTimeSeconds
			if left <= 0 {
				exhaust = true
			}
		}
		inCooldown := false
		if cooldownSeconds > 0 && lastActiveSlot != "" && strings.ToLower(strings.TrimSpace(lastActiveSlot)) == s && lastActiveAt != nil && !lastActiveAt.IsZero() {
			if now.Sub(lastActiveAt.UTC()) < time.Duration(cooldownSeconds)*time.Second {
				inCooldown = true
			}
		}
		cands = append(cands, cand{slot: s, known: ok && budgetSeconds > 0, left: left, exhaust: exhaust, cooldown: inCooldown})
	}

	sort.SliceStable(cands, func(i, j int) bool {
		// Prefer non-exhausted, non-cooldown.
		if cands[i].exhaust != cands[j].exhaust {
			return !cands[i].exhaust
		}
		if cands[i].cooldown != cands[j].cooldown {
			return !cands[i].cooldown
		}
		// Prefer higher time-left when known; otherwise deterministic by slot.
		if cands[i].known && cands[j].known && cands[i].left != cands[j].left {
			return cands[i].left > cands[j].left
		}
		if cands[i].known != cands[j].known {
			return cands[i].known
		}
		return cands[i].slot < cands[j].slot
	})

	for _, c := range cands {
		if c.exhaust {
			continue
		}
		if c.cooldown {
			continue
		}
		target = c.slot
		break
	}
	if target == "" {
		// Fall back: allow cooldown, but still avoid exhausted.
		for _, c := range cands {
			if c.exhaust {
				continue
			}
			target = c.slot
			break
		}
	}
	if target == "" {
		// Worst case: pick first deterministic.
		target = cands[0].slot
	}

	for _, c := range cands {
		if c.slot == target {
			continue
		}
		fallback = c.slot
		break
	}
	return target, fallback
}

func uniqueSorted(in []string) []string {
	seen := map[string]bool{}
	out := make([]string, 0, len(in))
	for _, s := range in {
		s = strings.TrimSpace(s)
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}
