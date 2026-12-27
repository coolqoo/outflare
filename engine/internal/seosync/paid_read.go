package seosync

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/jobs"
	"github.com/outflareai/outflare/engine/internal/outcomes"
)

// PaidRead checks the budget, runs one metered operation, and books its
// charge. read returns the bill even if the caller could not use the data
// (e.g. a later SERP page failed). Its provider error stays with the caller;
// this function returns a budget or accounting error separately.
func PaidRead(ctx context.Context, pool *pgxpool.Pool, o *connectors.Opened, unit string, estimate float64,
	read func(context.Context) connectors.SEOCost, book func(context.Context, jobs.Querier, connectors.SEOCost) error,
) (Budget, error) {
	prepare := ctx
	var db jobs.Querier = pool
	var tx pgx.Tx
	if o.Integration.Connector == "goanyapi" {
		// All paid search, rank and overview reads share a credit balance.
		// Serialize on the integration row across workers/processes, and
		// use this SAME connection for every database operation through
		// settlement. Waiters cannot starve the holder of a pool slot.
		wait, cancel := context.WithTimeout(ctx, 90*time.Second)
		defer cancel()
		var err error
		tx, err = pool.BeginTx(wait, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
		if err != nil {
			return Budget{}, err
		}
		defer func() {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer stop()
			_ = tx.Rollback(cleanup) // no-op after commit
		}()
		var id string
		err = tx.QueryRow(wait, `SELECT id::text FROM integrations
			WHERE workspace_id=$1 AND id=$2 AND connector='goanyapi' AND status='connected' AND updated_at=$3
			FOR NO KEY UPDATE`, o.WorkspaceID, o.ID, o.UpdatedAt).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return Budget{}, connectors.Errf(connectors.ErrInvalid, "GoAnyAPI connection was changed or disconnected; refresh it before making another paid read")
		}
		if err != nil {
			return Budget{}, err
		}
		// A new brand-owned connection can supersede a shared one without
		// touching the shared row. Recheck its scope in a fresh snapshot
		// after waiting, not in the original lock statement's snapshot.
		if brand := outcomes.BrandFrom(ctx); brand != "" {
			var serves bool
			if err := tx.QueryRow(wait, `SELECT integration_serves(i, $2::uuid) FROM integrations i WHERE id=$1`, o.ID, brand).Scan(&serves); err != nil {
				return Budget{}, err
			}
			if !serves {
				return Budget{}, connectors.Errf(connectors.ErrInvalid, "GoAnyAPI connection no longer serves this brand")
			}
		}
		prepare, db = wait, tx
	}
	b, err := BudgetIn(prepare, db, o.WorkspaceID, o.ID, unit)
	if err != nil {
		return b, err
	}
	if err := CheckBudget(prepare, db, o.WorkspaceID, o.ID, o.Name, b, estimate); err != nil {
		return b, err
	}
	call, stop := context.WithTimeout(ctx, 90*time.Second)
	defer stop()
	cost := read(call)

	settle := ctx
	if tx != nil {
		// Cancellation may interrupt page two after page one was billed.
		// Still settle a known charge before releasing the row lock.
		var done context.CancelFunc
		settle, done = context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer done()
	}
	if cost.USD > 0 || cost.Units > 0 {
		if err := book(settle, db, cost); err != nil {
			return b, err
		}
	}
	if tx != nil {
		if err := tx.Commit(settle); err != nil {
			return b, err
		}
	}
	b.Spent += amountOf(unit, cost)
	return b, nil
}
