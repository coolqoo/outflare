package api

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/outflareai/outflare/engine/internal/auth"
	"github.com/outflareai/outflare/engine/internal/connectors/cftempmail"
)

// The Worker secret covers the entire catch-all, not a brand or an individual
// mailbox. Only an actual workspace owner/admin can open this on-demand view.
func (s *Server) cfTempInbox(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "private, no-store")
	a := accessFrom(r.Context())
	if a.SessionID == "" || a.TokenID != "" || a.ViewID != "" || a.RoleID != nil || (a.Role != auth.RoleAdmin && a.Role != auth.RoleOwner) {
		writeError(w, r, 403, "forbidden", "A signed-in workspace owner or admin is required to read this inbox.")
		return
	}
	if !s.needIntegrations(w, r) {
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
	id := r.PathValue("message")
	if id != "" && !validUUID(id) {
		writeError(w, r, 404, "not_found", "message not found")
		return
	}
	page := 1
	if id == "" && r.URL.Query().Has("page") {
		n, err := strconv.Atoi(r.URL.Query().Get("page"))
		if err != nil || n <= 0 || n > 1000000 {
			writeError(w, r, 400, "invalid_request", "page must be between 1 and 1000000")
			return
		}
		page = n
	}
	o, err := s.integrations.Open(r.Context(), s.pool, a.WorkspaceID, it.ID)
	if err != nil {
		connectorError(w, r, err)
		return
	}
	v := cftempmail.Connector{}
	if id == "" {
		p, err := v.List(r.Context(), o.Client, o.Creds, page, 20)
		if err != nil {
			connectorError(w, r, err)
			return
		}
		writeJSON(w, 200, p)
		return
	}
	d, err := v.Read(r.Context(), o.Client, o.Creds, id)
	if errors.Is(err, cftempmail.ErrMissing) {
		writeError(w, r, 404, "not_found", "message not found")
		return
	}
	if err != nil {
		connectorError(w, r, err)
		return
	}
	writeJSON(w, 200, d)
}
