package api

import (
	"context"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/outflareai/outflare/engine/internal/connectors"
)

// Built-in widgets the website script loads by itself, starting with the
// brand's support chat widget. A site key with chat_widget on gets, with
// the answer to its events, the key of the brand's enabled chat widget
// whose allowed origins match the requesting page's Origin, so the site
// needs no separate chat embed snippet.

// brandChatWidget is one enabled support chat widget owned by a brand.
type brandChatWidget struct {
	id, key string
	origins []string
}

// siteWidgetTTL is how long a server remembers a brand's enabled chat
// widgets between looks, so the script's requests don't each query the DB.
const siteWidgetTTL = 30 * time.Second

type siteWidgetCache struct {
	mu sync.Mutex
	m  map[string]siteWidgetCached
}

type siteWidgetCached struct {
	at      time.Time
	widgets []brandChatWidget
}

func (c *siteWidgetCache) get(brand string) ([]brandChatWidget, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	x, ok := c.m[brand]
	if !ok || time.Since(x.at) > siteWidgetTTL {
		return nil, false
	}
	return x.widgets, true
}

func (c *siteWidgetCache) put(brand string, widgets []brandChatWidget) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.m == nil || len(c.m) > 10000 {
		c.m = map[string]siteWidgetCached{}
	}
	c.m[brand] = siteWidgetCached{time.Now(), widgets}
}

func (c *siteWidgetCache) invalidate(brand string) {
	if brand == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.m, brand)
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

// siteChatWidgetKey picks the widget key to display on a site key view:
// when the site key lists origins, prefer the first enabled widget whose
// allowed origins overlap them; otherwise fall back to the first widget.
func siteChatWidgetKey(widgets []brandChatWidget, siteOrigins []string) string {
	if len(widgets) == 0 {
		return ""
	}
	if len(siteOrigins) > 0 {
		for _, w := range widgets {
			if originsOverlap(w.origins, siteOrigins) {
				return w.key
			}
		}
	}
	return widgets[0].key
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

// siteWidgetsFor is what a key's script is told about built-in widgets,
// nil when it loads none.
func (s *Server) siteWidgetsFor(ctx context.Context, k siteKeyRow, origin string) map[string]any {
	if !k.chatWidget || k.brandID == nil {
		return nil
	}
	widgets, ok := s.widgetCache.get(*k.brandID)
	if !ok {
		var err error
		if widgets, err = s.brandChatWidgets(ctx, s.pool, k.workspaceID, *k.brandID); err != nil {
			// The events were taken; the widget waits for the next answer.
			s.log.Warn("site widget: reading the brand's widgets", "error", err, "request_id", RequestID(ctx))
			return nil
		}
		s.widgetCache.put(*k.brandID, widgets)
	}
	key := matchChatWidgetForOrigin(widgets, origin)
	if key == "" {
		return nil
	}
	return map[string]any{"chat": map[string]any{"key": key}}
}
