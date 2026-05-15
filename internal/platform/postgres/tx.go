package postgres

import (
	"context"

	"github.com/evierinch/ccg-auto-scribe/internal/platform/sideeffects"
	"github.com/jackc/pgx/v5"
)

type BeginTx interface {
	BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error)
}

func WithTx(ctx context.Context, db BeginTx, opts pgx.TxOptions, fn func(context.Context, pgx.Tx) error) error {
	tx, err := db.BeginTx(ctx, opts)
	if err != nil {
		return err
	}

	fnErr := fn(ctx, tx)
	return sideeffects.FinishTx(ctx, tx, fnErr)
}
