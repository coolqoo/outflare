package api

import (
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/outflareai/outflare/engine/internal/auth"
	"github.com/outflareai/outflare/engine/internal/connectors/cftempmail"
	"github.com/outflareai/outflare/engine/internal/mailbox"
	"github.com/outflareai/outflare/engine/internal/quota"
)

func cfMailboxAdmin(a *access) bool {
	return !(a.SessionID == "" || a.TokenID != "" || a.ViewID != "" || a.RoleID != nil || a.Brands != nil || (a.Role != auth.RoleOwner && a.Role != auth.RoleAdmin))
}

// Only a workspace administrator may grant normal brand Inbox readers access
// to a recipient. The key is deployment-wide; headers can never grant access.
func (s *Server) bindCFMailbox(w http.ResponseWriter, r *http.Request) {
	a := accessFrom(r.Context())
	if !cfMailboxAdmin(a) {
		writeError(w, r, 403, "forbidden", "A signed-in workspace owner or admin must bind the recipient.")
		return
	}
	if !s.needIntegrations(w, r) {
		return
	}
	if s.inbox == nil || s.inbox.Connectors == nil {
		writeError(w, r, http.StatusServiceUnavailable, "unavailable", "The mailbox sync service is not configured on this server.")
		return
	}
	it, ok := s.loadIntegration(w, r)
	if !ok {
		return
	}
	if it.Connector != cftempmail.ID {
		writeError(w, r, 404, "not_found", "CF Temp Mail connection not found")
		return
	}
	var req struct {
		Recipient string `json:"recipient"`
		BrandID   string `json:"brand_id"`
		Purpose   string `json:"purpose"`
	}
	if !decode(w, r, &req) {
		return
	}
	if req.Purpose == "" {
		req.Purpose = "outreach"
	}
	if req.Purpose != "outreach" && req.Purpose != "support" {
		writeError(w, r, 400, "invalid_request", "Choose outreach (regular Inbox) or support.")
		return
	}
	email, ok := validEmail(req.Recipient)
	if !ok || strings.ContainsAny(email, "*\r\n") || !validUUID(req.BrandID) {
		writeError(w, r, 400, "invalid_request", "Choose one brand and one exact To address (not a wildcard or a display name).")
		return
	}
	if !s.allowQuota(w, r, a.WorkspaceID, quota.Mailboxes, 1) {
		return
	}
	ctx := r.Context()
	var id string
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var tid string
		err := tx.QueryRow(ctx, `SELECT i.id FROM integrations i JOIN brands b ON b.id=$3 AND b.workspace_id=i.workspace_id AND b.status='active' WHERE i.id=$1 AND i.workspace_id=$2 AND i.connector='cf_temp_mail' AND i.status='connected' AND i.brand_kind IS DISTINCT FROM 'split' AND (i.brand_id=b.id OR i.brand_kind='shared') AND integration_serves(i,b.id) FOR UPDATE OF i,b`, it.ID, a.WorkspaceID, req.BrandID).Scan(&tid)
		if errors.Is(err, pgx.ErrNoRows) {
			return errInvalid("This active brand must be served by this connected Worker. Check the connection’s brand sharing settings.")
		}
		if err != nil {
			return err
		}
		test, err := mailbox.IsTestWorkspace(ctx, tx, a.WorkspaceID)
		if err != nil {
			return err
		}
		if test {
			return errInvalid("Test workspaces cannot bind a real Worker mailbox.")
		}
		o, err := s.integrations.Open(ctx, tx, a.WorkspaceID, tid)
		if err != nil {
			return err
		}
		err = tx.QueryRow(ctx, `INSERT INTO mailboxes(workspace_id,brand_id,email,provider,smtp_host,smtp_port,smtp_username,imap_host,imap_port,imap_username,credentials,status,source,has_login,smtp_ok,integration_id,purpose)
   VALUES($1,$2,$3,'other','',0,'','',0,'',''::bytea,'active','cf_temp_mail',false,false,$4,$5)
   ON CONFLICT DO NOTHING RETURNING id`, a.WorkspaceID, req.BrandID, email, it.ID, req.Purpose).Scan(&id)
		if errors.Is(err, pgx.ErrNoRows) {
			return errInvalid("This address is already a mailbox; its existing connection was not changed.")
		}
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO cf_temp_mail_sync(mailbox_id,integration_id,brand_id,recipient,origin) VALUES($1,$2,$3,$4,$5)`, id, it.ID, req.BrandID, email, o.Creds["origin"])
		if err != nil {
			return err
		}
		if err = s.inbox.QueueNow(ctx, tx, a.WorkspaceID, id); err != nil {
			return err
		}
		return record(ctx, tx, &a.principal, a.WorkspaceID, "mailbox.connected", "mailbox", id, map[string]any{"source": cftempmail.ID, "integration_id": it.ID, "brand_id": req.BrandID, "purpose": req.Purpose})
	})
	var invalid errInvalid
	switch {
	case errors.As(err, &invalid):
		writeError(w, r, 409, "conflict", string(invalid))
	case err != nil:
		s.internal(w, r, err)
	default:
		writeJSON(w, 201, map[string]string{"mailbox_id": id})
	}
}

// setCFOutbound grants or revokes one exact Support sender. Revocation never
// depends on a working Worker, its route, or the ability to decrypt its keys.
func (s *Server) setCFOutbound(w http.ResponseWriter, r *http.Request) {
	a := accessFrom(r.Context())
	if !cfMailboxAdmin(a) {
		writeError(w, r, 403, "forbidden", "A signed-in workspace owner or admin must change a Worker sender.")
		return
	}
	id := r.PathValue("id")
	if !validUUID(id) {
		writeError(w, r, 404, "not_found", "CF Temp Mail mailbox not found")
		return
	}
	var req struct {
		Enabled *bool `json:"enabled"`
	}
	if !decode(w, r, &req) {
		return
	}
	if req.Enabled == nil {
		writeError(w, r, 400, "invalid_request", "Provide enabled: true or false.")
		return
	}

	ctx, ws, enable := r.Context(), a.WorkspaceID, *req.Enabled
	var integration, brand, email, origin string
	var verifiedAt time.Time
	if enable {
		if !s.needIntegrations(w, r) {
			return
		}
		var eligible bool
		err := s.pool.QueryRow(ctx, `SELECT b.integration_id, b.brand_id, b.recipient, b.origin,
			m.purpose='support' AND NOT w.test AND EXISTS (SELECT FROM cf_temp_mail_active_bindings v WHERE v.mailbox_id=b.mailbox_id)
			FROM cf_temp_mail_sync b JOIN mailboxes m ON m.id=b.mailbox_id AND m.source='cf_temp_mail'
			JOIN workspaces w ON w.id=m.workspace_id WHERE m.workspace_id=$1 AND m.id=$2`, ws, id).
			Scan(&integration, &brand, &email, &origin, &eligible)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			writeError(w, r, 404, "not_found", "CF Temp Mail mailbox not found")
			return
		case err != nil:
			s.internal(w, r, err)
			return
		case !eligible:
			writeError(w, r, 409, "conflict", "Only an active, bound Support mailbox in a live workspace can send.")
			return
		}
		o, err := s.integrations.Open(ctx, s.pool, ws, integration)
		if err != nil || o.Creds["origin"] != origin {
			writeError(w, r, 409, "conflict", "Restore the original Worker connection, or explicitly bind this address to the replacement Worker.")
			return
		}
		if strings.TrimSpace(o.Creds["send_key"]) == "" {
			writeError(w, r, 409, "conflict", "Configure a send secret on the bound Worker connection first.")
			return
		}
		// Verify the route with a read-only request, without holding DB locks.
		ok, err := (cftempmail.Connector{}).CanSend(ctx, o.Client, o.Creds, email)
		if err != nil || !ok {
			writeError(w, r, 409, "conflict", "The Worker did not confirm an enabled sender route for this address. Check its mail settings and read credential.")
			return
		}
		verifiedAt = o.UpdatedAt
	}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if enable {
			// Pin the Worker revision and the current identities; re-evaluate the
			// effective binding below in a fresh statement after waiting for locks.
			var activeID string
			err := tx.QueryRow(ctx, `SELECT i.id FROM integrations i JOIN mailboxes m ON m.integration_id=i.id
				JOIN brands br ON br.id=m.brand_id JOIN workspaces w ON w.id=m.workspace_id
				WHERE i.id=$1 AND m.id=$2 AND w.id=$3 AND br.id=$4 AND i.updated_at=$5
				FOR SHARE OF i,m,br,w`, integration, id, ws, brand, verifiedAt).Scan(&activeID)
			if errors.Is(err, pgx.ErrNoRows) {
				return errInvalid("This connection changed during verification. Recheck the sender settings.")
			}
			if err != nil {
				return err
			}
			tag, err := tx.Exec(ctx, `UPDATE cf_temp_mail_sync b SET send_enabled=true FROM cf_temp_mail_active_bindings v
				JOIN mailboxes m ON m.id=v.mailbox_id JOIN workspaces w ON w.id=m.workspace_id
				WHERE b.mailbox_id=v.mailbox_id AND b.mailbox_id=$1 AND v.integration_id=$2 AND v.brand_id=$3 AND
				v.recipient=$4 AND v.origin=$5 AND m.purpose='support' AND w.id=$6 AND NOT w.test`, id, integration, brand, email, origin, ws)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return errInvalid("This address is no longer an active Support binding for this brand.")
			}
		} else {
			err := tx.QueryRow(ctx, `UPDATE cf_temp_mail_sync b SET send_enabled=false FROM mailboxes m
				WHERE b.mailbox_id=m.id AND m.source='cf_temp_mail' AND m.workspace_id=$1 AND m.id=$2
				RETURNING b.brand_id,b.integration_id`, ws, id).Scan(&brand, &integration)
			if errors.Is(err, pgx.ErrNoRows) {
				return errNotFound
			}
			if err != nil {
				return err
			}
		}
		return record(ctx, tx, &a.principal, ws, "support.cf_sender_updated", "mailbox", id, map[string]any{"enabled": enable, "integration_id": integration, "brand_id": brand})
	})
	var invalid errInvalid
	switch {
	case errors.Is(err, errNotFound):
		writeError(w, r, 404, "not_found", "CF Temp Mail mailbox not found")
	case errors.As(err, &invalid):
		writeError(w, r, 409, "conflict", string(invalid))
	case err != nil:
		s.internal(w, r, err)
	default:
		writeJSON(w, 200, map[string]bool{"enabled": enable})
	}
}
