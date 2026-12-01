package api

import (
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/outflareai/outflare/engine/internal/auth"
	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/connectors/plugins"
)

func (s *Server) routesPayments(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/workspaces/{ws}/integrations/{id}/payment-sync", s.inWorkspace(auth.ScopeIntegrationsRead, s.getPaymentSync))
	mux.HandleFunc("POST /v1/workspaces/{ws}/integrations/{id}/payment-sync", s.inWorkspace(auth.ScopeIntegrationsManage, s.runPaymentSync))
}

type paymentSyncView struct {
	IntegrationID string        `json:"integration_id"`
	Connector     string        `json:"connector"`
	Phase         string        `json:"phase"`
	Totals        paymentTotals `json:"totals"`
	LastRunAt     *time.Time    `json:"last_run_at"`
	LastSuccessAt *time.Time    `json:"last_success_at"`
	LastError     *string       `json:"last_error"`
	BackfilledAt  *time.Time    `json:"backfilled_at"`
}

// paymentIntegration loads a payment connection, or answers 404.
func (s *Server) paymentIntegration(w http.ResponseWriter, r *http.Request) (connectors.Integration, bool) {
	a := accessFrom(r.Context())
	if !s.needIntegrations(w, r) {
		return connectors.Integration{}, false
	}
	i, ok := s.loadIntegration(w, r)
	if !ok {
		return i, false
	}
	payment := slices.Contains(s.paymentConnectors(), i.Connector)
	if plugins.IsID(i.Connector) {
		p, err := plugins.Get(r.Context(), s.pool, a.WorkspaceID, i.Connector)
		if err != nil && !errors.Is(err, plugins.ErrNotFound) {
			s.internal(w, r, err)
			return i, false
		}
		implementers := connectors.PluginImplementers("PaymentReader")
		payment = slices.ContainsFunc(p.Interfaces, func(name string) bool { return slices.Contains(implementers, name) })
		if payment && r.Method == http.MethodPost && p.Status != "enabled" {
			connectorError(w, r, connectors.PluginPaused(i.Connector))
			return i, false
		}
	}
	if !payment {
		writeError(w, r, http.StatusNotFound, "not_found", "payment connection not found: this integration does not read payments")
		return i, false
	}
	return i, true
}

func (s *Server) getPaymentSync(w http.ResponseWriter, r *http.Request) {
	i, ok := s.paymentIntegration(w, r)
	if !ok {
		return
	}
	v := paymentSyncView{IntegrationID: i.ID, Connector: i.Connector, Phase: "backfill"}
	err := s.pool.QueryRow(r.Context(), `SELECT p.phase, p.totals, p.last_run_at, p.last_success_at, p.last_error, p.backfilled_at
		FROM payment_syncs p JOIN integrations i ON i.workspace_id=p.workspace_id AND i.id=p.integration_id
		WHERE p.integration_id=$1 AND p.workspace_id=$2 AND p.brand_id=payment_connection_brand(i)`, i.ID, i.WorkspaceID).
		Scan(&v.Phase, &v.Totals, &v.LastRunAt, &v.LastSuccessAt, &v.LastError, &v.BackfilledAt)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		s.internal(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, v)
}

// runPaymentSync queues a sync now, instead of waiting for the next one.
func (s *Server) runPaymentSync(w http.ResponseWriter, r *http.Request) {
	a := accessFrom(r.Context())
	i, ok := s.paymentIntegration(w, r)
	if !ok {
		return
	}
	if i.Status != connectors.StatusConnected {
		writeError(w, r, http.StatusConflict, "conflict", "this connection is not working: test it or connect it again first")
		return
	}
	ctx := r.Context()
	var hasBrand bool
	if err := s.pool.QueryRow(ctx, `SELECT payment_connection_brand(i) IS NOT NULL FROM integrations i
		WHERE i.workspace_id=$1 AND i.id=$2`, a.WorkspaceID, i.ID).Scan(&hasBrand); err != nil {
		s.internal(w, r, err)
		return
	}
	if !hasBrand {
		writeError(w, r, http.StatusConflict, "conflict", "assign the payment connection to a single active brand before syncing")
		return
	}
	if err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := s.queuePaymentSync(ctx, tx, a.WorkspaceID, i.ID, fmt.Sprintf("%s:now:%d", i.ID, time.Now().Unix()/10)); err != nil {
			return err
		}
		return record(ctx, tx, &a.principal, a.WorkspaceID, "payments.sync_requested", "integration", i.ID, map[string]any{"connector": i.Connector})
	}); err != nil {
		s.internal(w, r, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]bool{"queued": true})
}
