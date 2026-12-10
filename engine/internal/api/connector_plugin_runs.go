package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/outflareai/outflare/engine/internal/audit"
	"github.com/outflareai/outflare/engine/internal/auth"
	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/connectors/plugins"
	"github.com/outflareai/outflare/engine/internal/jobs"
	"github.com/outflareai/outflare/engine/internal/track"
)

const runConnectorPluginJob = "connector_plugin.run"

var errPluginAccountChanged = errors.New("the provider account changed; request a new report for the current account")
var errSplitPluginOperation = errors.New("custom operations are unavailable on split connections because provider accounts are assigned to brands individually")

type connectorPluginRun struct {
	providerGeneration *int64
	ID                 string          `json:"id"`
	Brand              string          `json:"brand_id"`
	Integration        *string         `json:"integration_id,omitempty"`
	Connector          string          `json:"connector"`
	Digest             string          `json:"digest"`
	Operation          string          `json:"operation"`
	Status             string          `json:"status"`
	Input              json.RawMessage `json:"input"`
	Result             json.RawMessage `json:"result,omitempty"`
	ErrorCode          string          `json:"error_code,omitempty"`
	CreatedAt          time.Time       `json:"created_at"`
	FinishedAt         *time.Time      `json:"finished_at,omitempty"`
}

const pluginRunColumns = `id,brand_id,integration_id,connector,digest,operation,status,input,result,coalesce(error_code,''),created_at,finished_at,provider_generation`

func pluginRunRow(row pgx.Row) (connectorPluginRun, error) {
	var r connectorPluginRun
	err := row.Scan(&r.ID, &r.Brand, &r.Integration, &r.Connector, &r.Digest, &r.Operation, &r.Status, &r.Input, &r.Result, &r.ErrorCode, &r.CreatedAt, &r.FinishedAt, &r.providerGeneration)
	if errors.Is(err, pgx.ErrNoRows) {
		err = plugins.ErrNotFound
	}
	return r, err
}

func (s *Server) routesConnectorPluginRuns(mux *http.ServeMux) {
	read := auth.ScopeIntegrationsRead
	mux.HandleFunc("GET /v1/brands/{brand}/integrations/{id}/operations", s.onBrand(read, s.listPluginOperations))
	mux.HandleFunc("POST /v1/brands/{brand}/plugin-runs", s.onBrand(auth.ScopeIntegrationsManage, s.startPluginRun))
	mux.HandleFunc("GET /v1/brands/{brand}/plugin-runs", s.onBrand(read, s.listPluginRuns))
	mux.HandleFunc("GET /v1/brands/{brand}/plugin-runs/{id}", s.onBrand(read, s.getPluginRun))
}

func (s *Server) pluginConnection(ctx context.Context, q connectors.Querier, ws, brand, id string) (connectors.Integration, error) {
	if s.pluginStore() == nil || !validUUID(id) {
		return connectors.Integration{}, plugins.ErrNotFound
	}
	i := connectors.Integration{ID: id}
	err := q.QueryRow(ctx, `SELECT connector, coalesce(brand_kind,''), provider_generation FROM integrations i
		WHERE workspace_id=$1 AND id=$2 AND integration_serves_assigned_brand(i,$3) FOR SHARE`, ws, id, brand).Scan(&i.Connector, &i.BrandKind, &i.ProviderGeneration)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return i, plugins.ErrNotFound
	case err != nil:
		return i, err
	case !plugins.IsID(i.Connector):
		return i, plugins.ErrNotFound
	case i.BrandKind != connectors.KindBrand && i.BrandKind != connectors.KindShared:
		return i, errSplitPluginOperation
	}
	return i, nil
}

func (s *Server) listPluginOperations(w http.ResponseWriter, r *http.Request) {
	ctx, a := r.Context(), accessFrom(r.Context())
	i, err := s.pluginConnection(ctx, s.pool, a.WorkspaceID, a.Brand, r.PathValue("id"))
	if errors.Is(err, errSplitPluginOperation) {
		writeJSON(w, http.StatusOK, map[string]any{"data": []plugins.Operation{}})
		return
	}
	if err != nil {
		s.pluginError(w, r, err)
		return
	}
	current, err := plugins.Get(ctx, s.pool, a.WorkspaceID, i.Connector)
	if err != nil {
		s.pluginError(w, r, err)
		return
	}
	out := current.Operations
	if out == nil {
		out = []plugins.Operation{}
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": out})
}

func (s *Server) startPluginRun(w http.ResponseWriter, r *http.Request) {
	ctx, a := r.Context(), accessFrom(r.Context())
	var req struct {
		Integration string          `json:"integration_id"`
		Operation   string          `json:"operation"`
		Input       json.RawMessage `json:"input"`
	}
	if !decode(w, r, &req) {
		return
	}
	i, err := s.pluginConnection(ctx, s.pool, a.WorkspaceID, a.Brand, req.Integration)
	if errors.Is(err, errSplitPluginOperation) {
		writeError(w, r, http.StatusConflict, "not_available", err.Error())
		return
	}
	if err != nil {
		s.pluginError(w, r, err)
		return
	}
	p, err := plugins.Get(ctx, s.pool, a.WorkspaceID, i.Connector)
	if err != nil {
		s.pluginError(w, r, err)
		return
	}
	if p.Status != "enabled" {
		connectorError(w, r, connectors.PluginPaused(i.Connector))
		return
	}
	index := slices.IndexFunc(p.Operations, func(o plugins.Operation) bool { return o.ID == req.Operation })
	if index < 0 {
		s.pluginError(w, r, plugins.ErrNotFound)
		return
	}
	if err := plugins.ValidateOperationData(p.Operations[index].Input, req.Input); err != nil {
		s.pluginError(w, r, err)
		return
	}
	var out connectorPluginRun
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		locked, err := s.pluginConnection(ctx, tx, a.WorkspaceID, a.Brand, req.Integration)
		if err != nil {
			return err
		}
		if locked.ProviderGeneration != i.ProviderGeneration {
			return plugins.ErrConflict
		}
		out, err = pluginRunRow(tx.QueryRow(ctx, `INSERT INTO connector_plugin_runs(workspace_id,brand_id,integration_id,connector,digest,operation,input,provider_generation)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8) RETURNING `+pluginRunColumns, a.WorkspaceID, a.Brand, i.ID, i.Connector, p.Digest, req.Operation, req.Input, i.ProviderGeneration))
		if err != nil {
			return err
		}
		ws := a.WorkspaceID
		_, err = jobs.Enqueue(ctx, tx, jobs.NewJob{Kind: runConnectorPluginJob, WorkspaceID: &ws,
			Payload: map[string]string{"id": out.ID, "brand": out.Brand}, IdempotencyKey: out.ID})
		if err != nil {
			return err
		}
		return record(ctx, tx, &a.principal, ws, "connector_plugin.run_queued", "connector_plugin_run", out.ID, nil)
	})
	if err != nil {
		s.pluginError(w, r, err)
		return
	}
	writeJSON(w, http.StatusAccepted, out)
}

func (s *Server) getPluginRun(w http.ResponseWriter, r *http.Request) {
	ctx, a := r.Context(), accessFrom(r.Context())
	if !validUUID(r.PathValue("id")) {
		s.pluginError(w, r, plugins.ErrNotFound)
		return
	}
	out, err := s.readPluginRun(ctx, a.WorkspaceID, a.Brand, r.PathValue("id"))
	if err != nil {
		s.pluginError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) listPluginRuns(w http.ResponseWriter, r *http.Request) {
	ctx, a := r.Context(), accessFrom(r.Context())
	rows, err := s.pool.Query(ctx, `SELECT `+pluginRunColumns+` FROM connector_plugin_runs
		WHERE workspace_id=$1 AND brand_id=$2 ORDER BY created_at DESC,id DESC LIMIT 100`, a.WorkspaceID, a.Brand)
	if err != nil {
		s.pluginError(w, r, err)
		return
	}
	defer rows.Close()
	out := []connectorPluginRun{}
	for rows.Next() {
		v, err := pluginRunRow(rows)
		if err != nil {
			s.pluginError(w, r, err)
			return
		}
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		s.pluginError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": out})
}

func (s *Server) readPluginRun(ctx context.Context, ws, brand, id string) (connectorPluginRun, error) {
	return pluginRunRow(s.pool.QueryRow(ctx, `SELECT `+pluginRunColumns+` FROM connector_plugin_runs
		WHERE workspace_id=$1 AND brand_id=$2 AND id=$3`, ws, brand, id))
}

func (s *Server) runPluginJob(ctx context.Context, j jobs.Job) error {
	var payload struct{ ID, Brand string }
	if j.WorkspaceID == nil || json.Unmarshal(j.Payload, &payload) != nil || !validUUID(payload.ID) || !validUUID(payload.Brand) {
		return jobs.ErrPermanent
	}
	ws := *j.WorkspaceID
	run, err := s.readPluginRun(ctx, ws, payload.Brand, payload.ID)
	if errors.Is(err, plugins.ErrNotFound) || err == nil && run.Status != "queued" {
		return nil
	}
	if err != nil {
		return err
	}
	var result json.RawMessage
	if run.Integration != nil {
		result, err = s.invokePluginRun(ctx, ws, run)
	} else {
		err = plugins.ErrNotFound
	}
	if errors.Is(err, connectors.ErrPluginPaused) {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err == nil {
			// Allocation can change while the provider request is in flight.
			// Hold the connection row until the result is committed.
			var current connectors.Integration
			current, err = s.pluginConnection(ctx, tx, ws, run.Brand, *run.Integration)
			if err != nil && !errors.Is(err, plugins.ErrNotFound) && !errors.Is(err, errSplitPluginOperation) {
				return err
			}
			if err == nil && !run.owns(current) {
				err = errPluginAccountChanged
			}
		}
		code, status := "", "succeeded"
		if err != nil {
			status, result = "failed", nil
			switch {
			case errors.Is(err, plugins.ErrNotFound):
				code = "not_found"
			case errors.Is(err, errPluginAccountChanged):
				code = "provider_account_changed"
			case errors.Is(err, errSplitPluginOperation):
				code = "not_available"
			default:
				code = "connector_" + connectors.KindOf(err)
			}
			track.Fail(ctx, s.log, track.Event{Name: "connector_plugin.run_failed", WorkspaceID: ws, ActorType: "system", Surface: "job"}, code, err)
		}
		tag, err := tx.Exec(ctx, `UPDATE connector_plugin_runs SET status=$4,result=$5,error_code=NULLIF($6,''),finished_at=now()
			WHERE workspace_id=$1 AND brand_id=$2 AND id=$3 AND status='queued'`, ws, run.Brand, run.ID, status, result, code)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		if status == "failed" {
			return nil
		}
		return audit.Record(ctx, tx, audit.Event{WorkspaceID: ws, BrandID: run.Brand, ActorType: "system", Action: "connector_plugin.run_completed", TargetType: "connector_plugin_run", TargetID: run.ID})
	})
}

func (run connectorPluginRun) owns(i connectors.Integration) bool {
	return run.providerGeneration != nil && *run.providerGeneration > 0 && *run.providerGeneration == i.ProviderGeneration && i.Connector == run.Connector
}
func (s *Server) invokePluginRun(ctx context.Context, ws string, run connectorPluginRun) (json.RawMessage, error) {
	i, err := s.pluginConnection(ctx, s.pool, ws, run.Brand, *run.Integration)
	if err != nil {
		return nil, err
	}
	if !run.owns(i) {
		return nil, errPluginAccountChanged
	}
	c, err := s.pluginStore().ResolveVersion(ctx, ws, run.Connector, run.Digest)
	if err != nil {
		return nil, err
	}
	op, ok := c.(plugins.Operator)
	if !ok {
		return nil, plugins.ErrNotFound
	}
	operations := op.PluginOperations()
	index := slices.IndexFunc(operations, func(v plugins.Operation) bool { return v.ID == run.Operation })
	if index < 0 {
		return nil, plugins.ErrNotFound
	}
	o, err := s.integrations.Open(ctx, s.pool, ws, *run.Integration)
	if err != nil {
		return nil, err
	}
	if !run.owns(o.Integration) {
		return nil, errPluginAccountChanged
	}
	return op.RunPluginOperation(ctx, o.Creds, operations[index], run.Input)
}
