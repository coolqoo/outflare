package api

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/outflareai/outflare/engine/internal/audit"
	"github.com/outflareai/outflare/engine/internal/jobs"
)

func (s *Server) enqueuePluginDownload(w http.ResponseWriter, r *http.Request, in pluginDownloadInput) {
	ctx, a := r.Context(), accessFrom(r.Context())
	in.ID = uuid.NewString()
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		ws := a.WorkspaceID
		if _, err := tx.Exec(ctx, `INSERT INTO connector_plugin_downloads(workspace_id,id) VALUES($1,$2)`, ws, in.ID); err != nil {
			return err
		}
		_, err := jobs.Enqueue(ctx, tx, jobs.NewJob{Kind: pluginDownloadJob, WorkspaceID: &ws,
			IdempotencyKey: in.ID, Payload: in, MaxAttempts: 4})
		if err != nil {
			return err
		}
		action := "connector_plugin.download_queued"
		if in.Refresh {
			action = "connector_plugin.catalog_refresh_queued"
		}
		return record(ctx, tx, &a.principal, ws, action, "connector_plugin_download", in.ID, nil)
	})
	if err != nil {
		s.pluginError(w, r, err)
		return
	}
	writeJSON(w, http.StatusAccepted, pluginDownloadView{ID: in.ID, Status: "queued"})
}

func (s *Server) refreshPluginCatalog(w http.ResponseWriter, r *http.Request) {
	store := s.pluginStore()
	if store == nil || store.Remote == nil {
		writeError(w, r, http.StatusConflict, "not_configured", "this server has no signed plugin catalog configured")
		return
	}
	s.enqueuePluginDownload(w, r, pluginDownloadInput{Refresh: true})
}

func (s *Server) runPluginCatalogRefresh(ctx context.Context, j jobs.Job, ws, id string) error {
	store := s.pluginStore()
	entries, err := store.DownloadCatalog(ctx)
	if err == nil {
		err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			tag, err := tx.Exec(ctx, `UPDATE connector_plugin_downloads SET status='ready'
				WHERE workspace_id=$1 AND id=$2 AND status='queued'`, ws, id)
			if err != nil || tag.RowsAffected() == 0 {
				return err
			}
			data, err := json.Marshal(entries)
			if err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, `INSERT INTO connector_plugin_catalogs(workspace_id,entries,source) VALUES($1,$2,$3)
				ON CONFLICT (workspace_id) DO UPDATE SET entries=EXCLUDED.entries,source=EXCLUDED.source,refreshed_at=now()`, ws, data, store.Remote.Source()); err != nil {
				return err
			}
			return audit.Record(ctx, tx, audit.Event{WorkspaceID: ws, ActorType: "system",
				Action: "connector_plugin.catalog_refreshed", TargetType: "connector_plugin_download", TargetID: id})
		})
	}
	return s.finishPluginDownload(ctx, j, ws, id, err)
}
