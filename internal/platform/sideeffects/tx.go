package sideeffects

import (
	"context"

	"github.com/evierinch/ccg-auto-scribe/internal/platform/shadowtraffic"
)

type Tx interface {
	Commit(context.Context) error
	Rollback(context.Context) error
}

func IsDryRun(ctx context.Context) bool {
	return shadowtraffic.IsShadowTraffic(ctx)
}

func AllowWrites(ctx context.Context) bool {
	return !shadowtraffic.IsShadowTraffic(ctx)
}

// FinishTx enforces side-effect isolation for shadow traffic:
//
// - if fnErr != nil: always rollback and return fnErr
// - if shadow traffic: rollback (no-op writes) and return nil
// - else: commit
func FinishTx(ctx context.Context, tx Tx, fnErr error) error {
	if fnErr != nil {
		_ = tx.Rollback(ctx)
		return fnErr
	}

	if shadowtraffic.IsShadowTraffic(ctx) {
		_ = tx.Rollback(ctx)
		return nil
	}

	return tx.Commit(ctx)
}
