package api

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"

	"github.com/outflareai/outflare/engine/internal/audit"
	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/connectors/plugins"
	"github.com/outflareai/outflare/engine/internal/jobs"
)

const cleanupPluginHooksJob = "connector_plugin.cleanup_hooks"

type cleanupPluginHooks struct {
	Connector   string
	Digest      string
	Integration string
	RemoteIDs   []string
	Retained    bool `json:",omitempty"`
}

func queuePluginHookCleanup(ctx context.Context, tx pgx.Tx, ws string, plugin plugins.Installation) error {
	// An address with no remote subscriptions can be retired immediately.
	if _, err := tx.Exec(ctx, `DELETE FROM connection_hooks WHERE workspace_id=$1 AND connector=$2
		AND cleanup_job_id IS NULL AND cardinality(remote_ids)=0`, ws, plugin.Connector); err != nil {
		return err
	}
	// A second removal can retry teardown after the provider or credentials recovered.
	if _, err := tx.Exec(ctx, `UPDATE jobs j SET status='queued',attempts=0,run_at=now(),last_error=NULL
		FROM connection_hooks h WHERE h.workspace_id=$1 AND h.connector=$2 AND j.workspace_id=h.workspace_id
		AND j.id=h.cleanup_job_id AND j.kind=$3 AND j.status='dead'`, ws, plugin.Connector, cleanupPluginHooksJob); err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `SELECT integration_id,remote_ids FROM connection_hooks WHERE workspace_id=$1 AND connector=$2
		AND cleanup_job_id IS NULL FOR UPDATE`, ws, plugin.Connector)
	if err != nil {
		return err
	}
	hooks, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (cleanupPluginHooks, error) {
		p := cleanupPluginHooks{Connector: plugin.Connector, Digest: plugin.Digest, Retained: true}
		err := r.Scan(&p.Integration, &p.RemoteIDs)
		return p, err
	})
	if err != nil {
		return err
	}
	for _, h := range hooks {
		jobID, err := jobs.Enqueue(ctx, tx, jobs.NewJob{Kind: cleanupPluginHooksJob, WorkspaceID: &ws, Payload: h, MaxAttempts: 4})
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE connection_hooks SET cleanup_job_id=$3
			WHERE workspace_id=$1 AND integration_id=$2`, ws, h.Integration, jobID); err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) cleanupPluginHooksJob(ctx context.Context, j jobs.Job) error {
	var p cleanupPluginHooks
	if j.WorkspaceID == nil || json.Unmarshal(j.Payload, &p) != nil || !validUUID(p.Integration) || len(p.RemoteIDs) == 0 {
		return jobs.ErrPermanent
	}
	store := s.pluginStore()
	if store == nil {
		return errors.New("connector plugins are unavailable")
	}
	ws := *j.WorkspaceID
	i, creds, err := s.integrations.Load(ctx, s.pool, ws, p.Integration)
	if errors.Is(err, connectors.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if i.Connector != p.Connector {
		return jobs.ErrPermanent
	}
	if p.Retained {
		// Ignore a replay after successful teardown, even when this connection
		// has since registered a fresh subscription.
		err := s.pool.QueryRow(ctx, `SELECT remote_ids FROM connection_hooks
			WHERE workspace_id=$1 AND integration_id=$2 AND cleanup_job_id=$3`, ws, i.ID, j.ID).Scan(&p.RemoteIDs)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
	}
	if err := store.DeleteUninstalledHooks(ctx, ws, p.Connector, p.Digest, s.integrations.Client, creds, p.RemoteIDs); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if p.Retained {
			tag, err := tx.Exec(ctx, `DELETE FROM connection_hooks WHERE workspace_id=$1 AND integration_id=$2 AND cleanup_job_id=$3`, ws, i.ID, j.ID)
			if err != nil || tag.RowsAffected() == 0 {
				return err
			}
		}
		return audit.Record(ctx, tx, audit.Event{WorkspaceID: ws, ActorType: "system",
			Action: "connector_plugin.hooks_removed", TargetType: "integration", TargetID: i.ID})
	})
}
