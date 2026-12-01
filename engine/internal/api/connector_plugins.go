package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/outflareai/outflare/engine/internal/audit"
	"github.com/outflareai/outflare/engine/internal/auth"
	"github.com/outflareai/outflare/engine/internal/connectors/plugins"
	"github.com/outflareai/outflare/engine/internal/jobs"
	"github.com/outflareai/outflare/engine/internal/track"
)

const pluginDownloadJob = "connector_plugin.download"

func (s *Server) routesConnectorPlugins(mux *http.ServeMux) {
	read, manage := auth.ScopeIntegrationsRead, auth.ScopeIntegrationsManage
	const base = "/v1/workspaces/{ws}/plugins"
	mux.HandleFunc("GET "+base+"/catalog", s.inWorkspace(read, s.pluginCatalog))
	mux.HandleFunc("POST "+base+"/catalog/refresh", s.inWorkspace(manage, s.refreshPluginCatalog))
	mux.HandleFunc("POST "+base+"/packages", s.inWorkspace(manage, s.preparePlugin))
	mux.HandleFunc("GET "+base+"/packages/{digest}", s.inWorkspace(read, s.pluginPackage))
	mux.HandleFunc("GET "+base+"/downloads/{id}", s.inWorkspace(read, s.pluginDownload))
	mux.HandleFunc("GET "+base, s.inWorkspace(read, s.listPlugins))
	mux.HandleFunc("POST "+base, s.inWorkspace(manage, s.installPlugin))
	mux.HandleFunc("GET "+base+"/{connector}", s.inWorkspace(read, s.getPlugin))
	mux.HandleFunc("PATCH "+base+"/{connector}", s.inWorkspace(manage, s.updatePlugin))
	mux.HandleFunc("DELETE "+base+"/{connector}", s.inWorkspace(manage, s.removePlugin))
}

func (s *Server) pluginStore() *plugins.Store {
	if s.integrations == nil {
		return nil
	}
	p, _ := s.integrations.Plugins.(*plugins.Store)
	return p
}

func (s *Server) pluginError(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, plugins.ErrInvalid):
		writeError(w, r, http.StatusBadRequest, "invalid_request", err.Error())
	case errors.Is(err, plugins.ErrNotFound):
		writeError(w, r, http.StatusNotFound, "not_found", "connector plugin or package not found")
	case errors.Is(err, plugins.ErrConflict):
		writeError(w, r, http.StatusConflict, "conflict", err.Error()+". Refresh the plugin details and try again.")
	default:
		s.internal(w, r, err)
	}
}

func (s *Server) pluginCatalog(w http.ResponseWriter, r *http.Request) {
	data, err := plugins.Catalog()
	if err != nil {
		s.internal(w, r, err)
		return
	}
	out := make([]plugins.PackageInfo, 0, len(data))
	for _, item := range data {
		out = append(out, item.PackageInfo)
	}
	store := s.pluginStore()
	refresh := store != nil && store.Remote != nil
	if refresh {
		a := accessFrom(r.Context())
		entries, err := store.RemoteCatalogEntries(r.Context(), a.WorkspaceID)
		if err != nil {
			s.pluginError(w, r, err)
			return
		}
		for _, e := range entries {
			found := false
			for _, i := range out {
				if i.Digest == e.Digest {
					found = true
					break
				}
			}
			if !found {
				out = append(out, e.PackageInfo)
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": out, "refresh_available": refresh})
}

type pluginDownloadView struct {
	ID        string `json:"id"`
	Status    string `json:"status"`
	Digest    string `json:"digest,omitempty"`
	ErrorCode string `json:"error_code,omitempty"`
}

type pluginDownloadInput struct {
	Digest  string `json:"digest,omitempty"`
	Source  string `json:"catalog_source,omitempty"`
	Refresh bool   `json:"refresh,omitempty"`
	ID      string `json:"id"`
	URL     string `json:"url"`
}

func (s *Server) preparePlugin(w http.ResponseWriter, r *http.Request) {
	store := s.pluginStore()
	if store == nil {
		writeError(w, r, http.StatusServiceUnavailable, "unavailable", "connector plugins are unavailable")
		return
	}
	var req struct {
		Upload        []byte `json:"upload"`
		URL           string `json:"url"`
		CatalogDigest string `json:"catalog_digest"`
	}
	if !decodeLarge(w, r, &req, int64(plugins.MaxPackage)*4/3+4096) {
		return
	}
	n := 0
	if len(req.Upload) > 0 {
		n++
	}
	if req.URL != "" {
		n++
	}
	if req.CatalogDigest != "" {
		n++
	}
	if n != 1 {
		writeError(w, r, http.StatusBadRequest, "invalid_request", "provide exactly one plugin package source")
		return
	}
	ctx, a := r.Context(), accessFrom(r.Context())
	if req.URL != "" {
		if err := plugins.CheckURL(req.URL); err != nil {
			s.pluginError(w, r, err)
			return
		}
		s.enqueuePluginDownload(w, r, pluginDownloadInput{URL: req.URL})
		return
	}
	data := req.Upload
	trusted := false
	if req.CatalogDigest != "" {
		catalog, err := plugins.Catalog()
		if err != nil {
			s.pluginError(w, r, err)
			return
		}
		for _, item := range catalog {
			if item.Digest == req.CatalogDigest {
				data = item.Artifact()
				trusted = true
				break
			}
		}
		if !trusted {
			entries, err := store.RemoteCatalogEntries(ctx, a.WorkspaceID)
			if err != nil {
				s.pluginError(w, r, err)
				return
			}
			for _, e := range entries {
				if e.Digest == req.CatalogDigest {
					s.enqueuePluginDownload(w, r, pluginDownloadInput{URL: e.URL, Digest: e.Digest, Source: store.Remote.Source()})
					return
				}
			}
			s.pluginError(w, r, plugins.ErrNotFound)
			return
		}
	}
	p, err := store.Prepare(ctx, data)
	if err != nil {
		s.pluginError(w, r, err)
		return
	}
	var out plugins.PackageInfo
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		out, err = plugins.Put(ctx, tx, a.WorkspaceID, p, data, trusted)
		if err != nil {
			return err
		}
		return record(ctx, tx, &a.principal, a.WorkspaceID, "connector_plugin.package_validated", "connector_plugin", p.ConnectorID(), map[string]any{"digest": p.Digest})
	})
	if err != nil {
		s.pluginError(w, r, err)
		return
	}
	writeJSON(w, http.StatusCreated, out)
}

func (s *Server) pluginPackage(w http.ResponseWriter, r *http.Request) {
	a := accessFrom(r.Context())
	p, err := plugins.GetPackage(r.Context(), s.pool, a.WorkspaceID, r.PathValue("digest"))
	if err != nil {
		s.pluginError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, p)
}

func (s *Server) pluginDownload(w http.ResponseWriter, r *http.Request) {
	a := accessFrom(r.Context())
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		s.pluginError(w, r, plugins.ErrNotFound)
		return
	}
	var out pluginDownloadView
	err = s.pool.QueryRow(r.Context(), `SELECT id,status,coalesce(digest,''),coalesce(error_code,'')
		FROM connector_plugin_downloads WHERE workspace_id=$1 AND id=$2`, a.WorkspaceID, id).
		Scan(&out.ID, &out.Status, &out.Digest, &out.ErrorCode)
	if errors.Is(err, pgx.ErrNoRows) {
		err = plugins.ErrNotFound
	}
	if err != nil {
		s.pluginError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) downloadPluginJob(ctx context.Context, j jobs.Job) error {
	store := s.pluginStore()
	if store == nil {
		return errors.New("connector plugins are unavailable")
	}
	var in pluginDownloadInput
	if j.WorkspaceID == nil || json.Unmarshal(j.Payload, &in) != nil || in.ID == "" {
		return jobs.ErrPermanent
	}
	ws := *j.WorkspaceID
	var status string
	err := s.pool.QueryRow(ctx, `SELECT status FROM connector_plugin_downloads WHERE workspace_id=$1 AND id=$2`, ws, in.ID).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && status != "queued" {
		return nil
	}
	if err != nil {
		return err
	}
	if in.Refresh {
		return s.runPluginCatalogRefresh(ctx, j, ws, in.ID)
	}
	if in.Digest != "" && (store.Remote == nil || store.Remote.Source() != in.Source) {
		return s.finishPluginDownload(ctx, j, ws, in.ID, fmt.Errorf("%w: catalog source changed", plugins.ErrInvalid))
	}
	data, err := store.Fetch(ctx, in.URL)
	if err == nil && in.Digest != "" && plugins.Digest(data) != in.Digest {
		err = fmt.Errorf("%w: package digest differs from the signed catalog", plugins.ErrInvalid)
	}
	var p *plugins.Package
	if err == nil {
		p, err = store.Prepare(ctx, data)
	}
	if err == nil {
		err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			tag, err := tx.Exec(ctx, `UPDATE connector_plugin_downloads SET status='ready' WHERE workspace_id=$1 AND id=$2 AND status='queued'`, ws, in.ID)
			if err != nil || tag.RowsAffected() == 0 {
				return err
			}
			if _, err = plugins.Put(ctx, tx, ws, p, data, in.Digest != ""); err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, `UPDATE connector_plugin_downloads SET digest=$3 WHERE workspace_id=$1 AND id=$2`, ws, in.ID, p.Digest); err != nil {
				return err
			}
			return audit.Record(ctx, tx, audit.Event{WorkspaceID: ws, ActorType: "system", Action: "connector_plugin.package_validated", TargetType: "connector_plugin", TargetID: p.ConnectorID()})
		})
	}
	return s.finishPluginDownload(ctx, j, ws, in.ID, err)
}

func (s *Server) finishPluginDownload(ctx context.Context, j jobs.Job, ws, id string, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	code := "unavailable"
	switch {
	case errors.Is(err, plugins.ErrInvalid):
		code = "invalid_request"
	case errors.Is(err, plugins.ErrConflict):
		code = "conflict"
	case j.Attempt < j.MaxAttempts:
		return err
	}
	track.Fail(ctx, s.log, track.Event{Name: "connector_plugin.download_failed", WorkspaceID: ws, ActorType: "system", Surface: "job"}, code, err)
	_, err = s.pool.Exec(ctx, `UPDATE connector_plugin_downloads SET status='failed',error_code=$3 WHERE workspace_id=$1 AND id=$2 AND status='queued'`, ws, id, code)
	return err
}

func (s *Server) listPlugins(w http.ResponseWriter, r *http.Request) {
	a := accessFrom(r.Context())
	data, err := plugins.List(r.Context(), s.pool, a.WorkspaceID)
	if err != nil {
		s.pluginError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": data})
}

func (s *Server) getPlugin(w http.ResponseWriter, r *http.Request) {
	a := accessFrom(r.Context())
	id := r.PathValue("connector")
	current, err := plugins.Get(r.Context(), s.pool, a.WorkspaceID, id)
	if err != nil {
		s.pluginError(w, r, err)
		return
	}
	versions, err := plugins.Versions(r.Context(), s.pool, a.WorkspaceID, id)
	if err != nil {
		s.pluginError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"installation": current, "versions": versions})
}

func (s *Server) installPlugin(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Digest string `json:"digest"`
	}
	if !decode(w, r, &req) {
		return
	}
	s.changePlugin(w, r, "", req.Digest, "enabled", 0)
}

func (s *Server) updatePlugin(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Digest     string `json:"digest"`
		Status     string `json:"status"`
		Generation int64  `json:"generation"`
	}
	if !decode(w, r, &req) {
		return
	}
	if req.Generation < 1 || req.Status != "enabled" && req.Status != "disabled" {
		writeError(w, r, http.StatusBadRequest, "invalid_request", "provide the installation generation and the desired status")
		return
	}
	s.changePlugin(w, r, r.PathValue("connector"), req.Digest, req.Status, req.Generation)
}

func (s *Server) removePlugin(w http.ResponseWriter, r *http.Request) {
	n, err := strconv.ParseInt(r.URL.Query().Get("generation"), 10, 64)
	if err != nil || n < 1 {
		writeError(w, r, http.StatusBadRequest, "invalid_request", "provide the installation generation")
		return
	}
	s.changePlugin(w, r, r.PathValue("connector"), "", "removed", n)
}

func (s *Server) changePlugin(w http.ResponseWriter, r *http.Request, id, digest, status string, generation int64) {
	if s.pluginStore() == nil {
		writeError(w, r, http.StatusServiceUnavailable, "unavailable", "connector plugins are unavailable")
		return
	}
	ctx, a := r.Context(), accessFrom(r.Context())
	var out plugins.Installation
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		action := "connector_plugin.installed"
		if generation == 0 {
			p, err := plugins.GetPackage(ctx, tx, a.WorkspaceID, digest)
			if err != nil {
				return err
			}
			id = p.ConnectorID()
			if _, ok := s.integrations.Registry.Definition(id); ok {
				return plugins.ErrConflict
			}
		} else {
			prev, err := plugins.Get(ctx, tx, a.WorkspaceID, id)
			if err != nil {
				return err
			}
			if digest == "" {
				digest = prev.Digest
			}
			action = "connector_plugin." + status
			if digest != prev.Digest {
				action = "connector_plugin.version_changed"
			}
		}
		var err error
		out, err = plugins.Change(ctx, tx, a.WorkspaceID, id, digest, status, generation)
		if err != nil {
			return err
		}
		if status == "removed" {
			if err := s.queuePluginHookCleanup(ctx, tx, a.WorkspaceID, out); err != nil {
				return err
			}
		}

		return record(ctx, tx, &a.principal, a.WorkspaceID, action, "connector_plugin", id, map[string]any{"digest": digest, "generation": out.Generation})
	})
	if err != nil {
		s.pluginError(w, r, err)
		return
	}
	code := http.StatusOK
	if generation == 0 {
		code = http.StatusCreated
	}
	writeJSON(w, code, out)
}
