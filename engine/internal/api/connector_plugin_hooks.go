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

const cleanupPluginHooksJob = plugins.HookCleanupJob

func (s *Server) queuePluginHookCleanup(ctx context.Context, tx pgx.Tx, ws string, plugin plugins.Installation) error {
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
	rows, err := tx.Query(ctx, `SELECT integration_id,remote_ids,COALESCE(plugin_digest,$3) FROM connection_hooks WHERE workspace_id=$1 AND connector=$2
		AND cleanup_job_id IS NULL FOR UPDATE`, ws, plugin.Connector, plugin.Digest)
	if err != nil {
		return err
	}
	hooks, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (plugins.HookCleanup, error) {
		p := plugins.HookCleanup{Connector: plugin.Connector, Retained: true}
		err := r.Scan(&p.Integration, &p.RemoteIDs, &p.Digest)
		return p, err
	})
	if err != nil {
		return err
	}
	for _, h := range hooks {
		_, creds, err := s.integrations.Load(ctx, tx, ws, h.Integration)
		if err != nil {
			return err
		}
		if err := h.SealCredentials(s.integrations.Box, ws, creds); err != nil {
			return err
		}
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
	var p plugins.HookCleanup
	if j.WorkspaceID == nil || json.Unmarshal(j.Payload, &p) != nil || !validUUID(p.Integration) || len(p.RemoteIDs) == 0 {
		return jobs.ErrPermanent
	}
	if p.Completed {
		return nil
	}
	store := s.pluginStore()
	if store == nil {
		return errors.New("connector plugins are unavailable")
	}
	ws := *j.WorkspaceID
	var creds connectors.Creds
	useSnapshot := len(p.Credentials) > 0 && !p.Retained
	if !useSnapshot {
		i, saved, err := s.integrations.Load(ctx, s.pool, ws, p.Integration)
		if err != nil && !errors.Is(err, connectors.ErrNotFound) {
			return err
		}
		if errors.Is(err, connectors.ErrNotFound) {
			if len(p.Credentials) == 0 {
				// A job from before snapshots can no longer delete remotely.
				return jobs.ErrPermanent
			}
			useSnapshot = true
		} else if i.Connector != p.Connector {
			return jobs.ErrPermanent
		} else {
			creds = saved
		}
	}
	if p.Retained {
		// Ignore a replay after successful teardown, even when this connection
		// has since registered a fresh subscription.
		err := s.pool.QueryRow(ctx, `SELECT remote_ids FROM connection_hooks
			WHERE workspace_id=$1 AND integration_id=$2 AND cleanup_job_id=$3`, ws, p.Integration, j.ID).Scan(&p.RemoteIDs)
		if errors.Is(err, pgx.ErrNoRows) {
			var connected bool
			if err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM integrations WHERE workspace_id=$1 AND id=$2)`, ws, p.Integration).Scan(&connected); err != nil {
				return err
			}
			if connected {
				return nil
			}
			useSnapshot = true
		} else if err != nil {
			return err
		}
	}
	if useSnapshot {
		var err error
		creds, err = p.OpenCredentials(s.integrations.Box, ws)
		if err != nil {
			return err
		}
	}
	if err := store.DeleteUninstalledHooks(ctx, ws, p.Connector, p.Digest, s.integrations.Client, creds, p.RemoteIDs); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `UPDATE jobs SET payload=(payload-'credentials') || '{"completed":true}'::jsonb WHERE workspace_id=$1 AND id=$2`, ws, j.ID); err != nil {
			return err
		}
		if p.Retained {
			if _, err := tx.Exec(ctx, `DELETE FROM connection_hooks WHERE workspace_id=$1 AND integration_id=$2 AND cleanup_job_id=$3`, ws, p.Integration, j.ID); err != nil {
				return err
			}
		}
		return audit.Record(ctx, tx, audit.Event{WorkspaceID: ws, ActorType: "system",
			Action: "connector_plugin.hooks_removed", TargetType: "integration", TargetID: p.Integration})
	})
}
