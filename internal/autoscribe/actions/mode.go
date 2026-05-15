package actions

import (
	"os"
	"strings"
)

type Mode string

const (
	ModeDisabled        Mode = "disabled"
	ModeManual          Mode = "manual"
	ModeAuto            Mode = "auto"
	ModeOAuthManualOnly Mode = "oauth_manual_only"
)

func ParseMode(raw string) Mode {
	v := strings.ToLower(strings.TrimSpace(raw))
	switch v {
	case string(ModeDisabled):
		return ModeDisabled
	case string(ModeManual):
		return ModeManual
	case string(ModeAuto):
		return ModeAuto
	case string(ModeOAuthManualOnly):
		return ModeOAuthManualOnly
	default:
		return ModeManual
	}
}

func ModeFromEnv() Mode {
	return ParseMode(os.Getenv("AUTO_SCRIBE_ACTIONS_MODE"))
}
