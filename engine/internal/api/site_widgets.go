package api

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/outflareai/outflare/engine/internal/auth"
	"github.com/outflareai/outflare/engine/internal/connectors"
)

// Built-in widgets the website script loads by itself, starting with the
// brand's support chat widget. A site key with chat_widget on gets, with
// the widget configuration response, the key of the brand's enabled chat widget
// whose allowed origins match the requesting page's Origin, so the site
// needs no separate chat embed snippet.

// brandChatWidget is one enabled support chat widget owned by a brand.
type brandChatWidget struct {
	id, key string
	origins []string
}

// brandChatWidgets returns a brand's enabled support chat widgets, ordered
// oldest first. Scoped strictly by workspace and brand.
func (s *Server) brandChatWidgets(ctx context.Context, q connectors.Querier, ws, brand string) ([]brandChatWidget, error) {
	if brand == "" {
		return nil, nil
	}
	rows, err := q.Query(ctx, `
		SELECT id::text, key, allowed_origins
		FROM support_chat_widgets
		WHERE workspace_id = $1 AND brand_id = $2 AND enabled
		ORDER BY created_at, id`, ws, brand)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []brandChatWidget
	for rows.Next() {
		var w brandChatWidget
		if err := rows.Scan(&w.id, &w.key, &w.origins); err != nil {
			return nil, err
		}
		if !chatKeyRe.MatchString(w.key) {
			continue
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

func normalizeOrigin(origin string) string {
	u, err := url.Parse(strings.ToLower(strings.TrimSpace(origin)))
	if err != nil || u.Scheme == "" || u.Hostname() == "" {
		return ""
	}
	host := strings.TrimSuffix(u.Hostname(), ".")
	exact := u.Scheme + "://" + host
	if u.Port() != "" {
		exact += ":" + u.Port()
	}
	return exact
}

func parseWildcardOrigin(o string) (scheme, domain, port string, ok bool) {
	scheme, rest, found := strings.Cut(strings.ToLower(strings.TrimSpace(o)), "://*.")
	if !found || scheme == "" {
		return "", "", "", false
	}
	domain, port, _ = strings.Cut(strings.TrimSuffix(rest, "/"), ":")
	domain = strings.TrimSuffix(domain, ".")
	if domain == "" {
		return "", "", "", false
	}
	return scheme, domain, port, true
}

func singleOriginOverlap(x, y string) bool {
	if x == "" || y == "" {
		return false
	}
	if x == y {
		return true
	}
	sx, dx, px, wx := parseWildcardOrigin(x)
	sy, dy, py, wy := parseWildcardOrigin(y)
	if wx && wy {
		return sx == sy && px == py && (dx == dy || strings.HasSuffix(dx, "."+dy) || strings.HasSuffix(dy, "."+dx))
	}
	if wx {
		canon := sx + "://*." + dx
		if px != "" {
			canon += ":" + px
		}
		return originAllowed([]string{canon}, y)
	}
	if wy {
		canon := sy + "://*." + dy
		if py != "" {
			canon += ":" + py
		}
		return originAllowed([]string{canon}, x)
	}
	nx := normalizeOrigin(x)
	return nx != "" && nx == normalizeOrigin(y)
}

// originsOverlap reports whether any origin pattern in a overlaps any in b,
// handling exact origins and https://*.domain wildcards.
func originsOverlap(a, b []string) bool {
	for _, x := range a {
		for _, y := range b {
			if singleOriginOverlap(x, y) {
				return true
			}
		}
	}
	return false
}

// siteChatWidgetKey returns one representative key for the site key view.
// A single exact origin resolves exactly as the runtime does; with multiple
// origins or a wildcard, the actual key depends on the visiting origin.
// An unrestricted site key can use any of the brand's enabled widgets.
// Empty means no enabled widget matches the configured site origins.
func siteChatWidgetKey(widgets []brandChatWidget, siteOrigins []string) string {
	if len(widgets) == 0 {
		return ""
	}
	if len(siteOrigins) == 0 {
		return widgets[0].key
	}
	if len(siteOrigins) == 1 {
		if _, _, _, wildcard := parseWildcardOrigin(siteOrigins[0]); !wildcard {
			return matchChatWidgetForOrigin(widgets, siteOrigins[0])
		}
	}
	for _, w := range widgets {
		if originsOverlap(w.origins, siteOrigins) {
			return w.key
		}
	}
	return ""
}

// matchChatWidgetForOrigin returns the enabled widget key that may frame on
// origin: exact origin matches win over wildcard matches, and "" is returned
// when no widget allows origin (chatFrame enforces frame-ancestors).
func matchChatWidgetForOrigin(widgets []brandChatWidget, origin string) string {
	norm := normalizeOrigin(origin)
	if norm == "" {
		return ""
	}
	for _, w := range widgets {
		for _, o := range w.origins {
			if strings.Contains(o, "://*.") {
				continue
			}
			if normalizeOrigin(o) == norm {
				return w.key
			}
		}
	}
	for _, w := range widgets {
		if len(w.origins) > 0 && originAllowed(w.origins, norm) {
			return w.key
		}
	}
	return ""
}

// siteWidgets resolves the requesting page's functional widgets without
// recording a visit, setting a cookie or consuming the analytics quota.
func (s *Server) siteWidgets(w http.ResponseWriter, r *http.Request) {
	siteCORS(w)
	w.Header().Set("Cache-Control", "no-store")
	ctx := r.Context()
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1024))
	if err != nil {
		writeError(w, r, http.StatusRequestEntityTooLarge, "invalid_request", "the widget configuration request must be under 1 KB")
		return
	}
	var in struct {
		Key string `json:"key"`
	}
	if err := json.Unmarshal(body, &in); err != nil {
		writeError(w, r, http.StatusBadRequest, "invalid_request", "send a site key")
		return
	}
	conn := clientIP(r)
	if s.siteIPLimit.over(conn) {
		s.siteIPLimit.allow(w, r, conn)
		return
	}
	var k siteKeyRow
	if strings.HasPrefix(in.Key, auth.PrefixSiteKey) && len(in.Key) <= 100 {
		err = s.pool.QueryRow(ctx, `SELECT id::text, workspace_id::text, brand_id::text, origins, proxy_secret_hash, chat_widget FROM site_keys
			WHERE revoked_at IS NULL AND (key = $1 OR (previous_key = $1 AND previous_expires_at > now()))`, in.Key).
			Scan(&k.id, &k.workspaceID, &k.brandID, &k.origins, &k.proxyHash, &k.chatWidget)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			s.internal(w, r, err)
			return
		}
	}
	if k.id == "" {
		if s.siteIPLimit.allow(w, r, conn) {
			writeError(w, r, http.StatusUnauthorized, "unauthenticated", "the site key is not valid")
		}
		return
	}
	origin := r.Header.Get("Origin")
	if normalizeOrigin(origin) == "" || !s.siteOriginOK(r, k, origin) {
		writeError(w, r, http.StatusForbidden, "forbidden", "the site key does not allow this origin")
		return
	}
	if !s.widgetLimit.allow(w, r, k.id) {
		return
	}
	if k.proxyHash != nil && !s.widgetProxyLimit.allow(w, r, k.id+" "+siteClientIP(r, k)) {
		return
	}
	out := map[string]any{}
	if k.chatWidget && k.brandID != nil {
		widgets, err := s.brandChatWidgets(ctx, s.pool, k.workspaceID, *k.brandID)
		if err != nil {
			s.internal(w, r, err)
			return
		}
		if key := matchChatWidgetForOrigin(widgets, origin); key != "" {
			out["chat"] = map[string]any{"key": key}
		}
	}
	writeJSON(w, http.StatusOK, out)
}
