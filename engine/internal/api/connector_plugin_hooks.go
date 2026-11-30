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
}

func queuePluginHookCleanup(ctx context.Context, tx pgx.Tx, ws string, plugin plugins.Installation) error {
	rows, err := tx.Query(ctx, `DELETE FROM connection_hooks WHERE workspace_id=$1 AND connector=$2
		RETURNING integration_id,remote_ids`, ws, plugin.Connector)
	if err != nil {
		return err
	}
	hooks, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (cleanupPluginHooks, error) {
		p := cleanupPluginHooks{Connector: plugin.Connector, Digest: plugin.Digest}
		return p, r.Scan(&p.Integration, &p.RemoteIDs)
	})
	if err != nil {
		return err
	}
	for _, h := range hooks {
		if len(h.RemoteIDs) == 0 {
			continue
		}
		if _, err := jobs.Enqueue(ctx, tx, jobs.NewJob{Kind: cleanupPluginHooksJob, WorkspaceID: &ws, Payload: h, MaxAttempts: 4}); err != nil {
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
	c, err := store.ResolveRemovedForCleanup(ctx, ws, p.Connector, p.Digest)
	if errors.Is(err, plugins.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	h, ok := connectors.As[connectors.HookRegistrar](c)
	if !ok {
		return jobs.ErrPermanent
	}
	if err := h.DeleteHooks(ctx, s.integrations.Client, creds, p.RemoteIDs); err != nil {
		if errors.Is(err, plugins.ErrNotFound) {
			return nil
		}
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		return audit.Record(ctx, tx, audit.Event{WorkspaceID: ws, ActorType: "system",
			Action: "connector_plugin.hooks_removed", TargetType: "integration", TargetID: i.ID})
	})
}
