package outcomes

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// Native sources have stable namespaces. Plugins share the public "api"
// source, so their provider IDs belong to the individual connection.
func syncedExternalIDs(source, integration, external string) (legacy, scoped *string) {
	if source == SourceAPI && integration != "" {
		return nil, &external
	}
	return &external, nil
}

// syncedOutcome looks up either the new connection-local key or an older row
// this same connection already imported. table is "meetings" or "deals".
func syncedOutcome(ctx context.Context, tx pgx.Tx, table, ws, source, integration, external string) (id string, brand *string, allowed bool, err error) {
	_, scoped := syncedExternalIDs(source, integration, external)
	err = tx.QueryRow(ctx, `
		SELECT x.id, x.brand_id, ($4='' OR x.brand_id IS NOT NULL AND EXISTS (
			SELECT 1 FROM integrations i WHERE i.workspace_id=x.workspace_id AND i.id=NULLIF($4,'')::uuid AND integration_serves_assigned_brand(i,x.brand_id)))
		FROM `+table+` x
		WHERE x.workspace_id=$1 AND x.source=$2 AND (
			($5::text IS NULL AND x.external_id=$3) OR
			($5::text IS NOT NULL AND x.integration_id=NULLIF($4,'')::uuid AND
			  (x.connection_external_id=$5 OR (x.connection_external_id IS NULL AND x.external_id=$3))))
		ORDER BY x.connection_external_id NULLS LAST LIMIT 1 FOR UPDATE`, ws, source, external, integration, scoped).Scan(&id, &brand, &allowed)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil, true, nil
	}
	return
}
