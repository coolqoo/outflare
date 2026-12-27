package api_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/outflareai/outflare/engine/internal/api"
	"github.com/outflareai/outflare/engine/internal/quota"
	"github.com/outflareai/outflare/engine/internal/track"
)

// A site key's script loads the brand's matching enabled support chat widget
// only once chat_widget is turned on and the brand has an enabled widget whose
// allowed origins match the requesting page's Origin.
func TestSiteKeyLoadsChatWidget(t *testing.T) {
	e := freshEnv(t)
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	brandA := owner.must(201, "POST", base+"/brands", map[string]any{"name": "Northpeak", "website": "https://northpeak.example"})["id"].(string)
	brandB := owner.must(201, "POST", base+"/brands", map[string]any{"name": "Harbor", "website": "https://harbor.example"})["id"].(string)
	gA := "/v1/brands/" + brandA
	gB := "/v1/brands/" + brandB

	k := owner.must(201, "POST", gA+"/site-keys", map[string]any{
		"name":    "northpeak.example",
		"origins": []string{"https://northpeak.example", "https://app.northpeak.example", "https://docs.northpeak.example"},
	})
	key, id := k["key"].(string), k["id"].(string)
	if k["chat_widget"] != false || k["chat_widget_key"] != "" {
		t.Fatalf("new site key defaults: %v", k)
	}

	page := func(origin string) map[string]any {
		t.Helper()
		code, out := sendSiteWidgets(t, e.h, origin, key)
		if code != 200 {
			t.Fatalf("widget config (%s): %d %v", origin, code, out)
		}
		return out
	}

	// No chat widget yet: turning chat_widget on is refused.
	if out := owner.must(400, "PATCH", gA+"/site-keys/"+id, map[string]any{"chat_widget": true}); out["error"].(map[string]any)["code"] != "invalid_request" {
		t.Fatalf("without widget: %v", out)
	}

	// A disabled chat widget still blocks enabling and shows "".
	wWild := owner.must(201, "POST", gA+"/support/chat-widgets", map[string]any{
		"enabled":         false,
		"allowed_origins": []string{"northpeak.example"},
	})
	wWildID, wWildKey := wWild["id"].(string), wWild["key"].(string)
	if got := owner.must(200, "GET", gA+"/site-keys", nil)["data"].([]any)[0].(map[string]any); got["chat_widget_key"] != "" {
		t.Fatalf("disabled widget leaked into chat_widget_key: %v", got)
	}
	if out := owner.must(400, "PATCH", gA+"/site-keys/"+id, map[string]any{"chat_widget": true}); out["error"].(map[string]any)["code"] != "invalid_request" {
		t.Fatalf("with only disabled widget: %v", out)
	}

	// Brand B widget must never satisfy Brand A.
	wB := owner.must(201, "POST", gB+"/support/chat-widgets", map[string]any{
		"enabled":         true,
		"allowed_origins": []string{"harbor.example"},
	})
	wBKey := wB["key"].(string)
	if got := owner.must(200, "GET", gA+"/site-keys", nil)["data"].([]any)[0].(map[string]any); got["chat_widget_key"] != "" {
		t.Fatalf("cross-brand widget leaked: %v", got)
	}
	owner.must(400, "PATCH", gA+"/site-keys/"+id, map[string]any{"chat_widget": true})

	// Enable Brand A's wildcard widget.
	owner.must(200, "PATCH", gA+"/support/chat-widgets/"+wWildID, map[string]any{"enabled": true})
	if got := owner.must(200, "GET", gA+"/site-keys", nil)["data"].([]any)[0].(map[string]any); got["chat_widget_key"] != wWildKey {
		t.Fatalf("expected chat_widget_key %q, got %v", wWildKey, got["chat_widget_key"])
	}
	// Still off until toggled.
	if out := page("https://northpeak.example"); out["chat"] != nil {
		t.Fatalf("widgets returned while switch off: %v", out)
	}

	// Turn on chat_widget and verify site_key.updated event.
	events := track.Capture(t)
	on := owner.must(200, "PATCH", gA+"/site-keys/"+id, map[string]any{"chat_widget": true})
	if on["chat_widget"] != true || on["chat_widget_key"] != wWildKey {
		t.Fatalf("enabled chat_widget: %v", on)
	}
	if ev := named(events(), "site_key.updated"); len(ev) != 1 {
		t.Fatalf("expected site_key.updated event, got %+v", ev)
	}

	// Matching origin returns chat.key.
	out := page("https://docs.northpeak.example")
	chat, _ := out["chat"].(map[string]any)
	if chat["key"] != wWildKey {
		t.Fatalf("expected wildcard widget %q, got %v", wWildKey, out)
	}

	// Add a second enabled widget for exact origin app.northpeak.example.
	// Exact origin must beat wildcard, and updated selection must take effect immediately.
	wExact := owner.must(201, "POST", gA+"/support/chat-widgets", map[string]any{
		"enabled":         true,
		"allowed_origins": []string{"https://app.northpeak.example"},
	})
	wExactID, wExactKey := wExact["id"].(string), wExact["key"].(string)

	out = page("https://app.northpeak.example")
	if chat, _ := out["chat"].(map[string]any); chat["key"] != wExactKey {
		t.Fatalf("expected exact widget %q over wildcard %q, got %v", wExactKey, wWildKey, out)
	}
	out = page("https://docs.northpeak.example")
	if chat, _ := out["chat"].(map[string]any); chat["key"] != wWildKey {
		t.Fatalf("expected wildcard widget %q for docs origin, got %v", wWildKey, out)
	}

	// Non-matching Origin (even if allowed by site key's empty/other origins)
	// gets no widgets field.
	kAny := owner.must(201, "POST", gA+"/site-keys", map[string]any{"name": "open", "origins": []string{}})
	owner.must(200, "PATCH", gA+"/site-keys/"+kAny["id"].(string), map[string]any{"chat_widget": true})
	code, out := sendSiteWidgets(t, e.h, "https://unlisted.example", kAny["key"].(string))
	if code != 200 || out["chat"] != nil {
		t.Fatalf("non-matching origin should return no widgets: %d %v", code, out)
	}

	// Moving a site key with chat_widget on to a brand without an enabled widget fails.
	brandC := owner.must(201, "POST", base+"/brands", map[string]any{"name": "Empty", "website": "https://empty.example"})["id"].(string)
	owner.must(400, "PATCH", gA+"/site-keys/"+id, map[string]any{"brand_id": brandC})

	// Disabling the exact widget affects the next request immediately (falls back to wildcard).
	owner.must(200, "PATCH", gA+"/support/chat-widgets/"+wExactID, map[string]any{"enabled": false})
	out = page("https://app.northpeak.example")
	if chat, _ := out["chat"].(map[string]any); chat["key"] != wWildKey {
		t.Fatalf("expected immediate fallback to wildcard %q after disabling exact widget, got %v", wWildKey, out)
	}

	// Deleting the wildcard widget affects the next request immediately (returns no widgets).
	owner.must(204, "DELETE", gA+"/support/chat-widgets/"+wWildID, nil)
	if out := page("https://app.northpeak.example"); out["chat"] != nil {
		t.Fatalf("expected no widgets immediately after delete, got %v", out)
	}

	// Turning chat_widget off stops returning widgets even when a widget is enabled again.
	owner.must(200, "PATCH", gA+"/support/chat-widgets/"+wExactID, map[string]any{"enabled": true})
	owner.must(200, "PATCH", gA+"/site-keys/"+id, map[string]any{"chat_widget": false})
	if out := page("https://app.northpeak.example"); out["chat"] != nil {
		t.Fatalf("expected no widgets after turning chat_widget off, got %v", out)
	}

	// Brand routes do not permit moving a chat widget across brands (the
	// retired workspace route returns 410 in production).
	owner.must(400, "PATCH", gA+"/support/chat-widgets/"+wExactID, map[string]any{"brand_id": brandC})

	// Creating/enabling/disabling a widget on Brand C does not affect Brand A's selection.
	kC := owner.must(201, "POST", "/v1/brands/"+brandC+"/site-keys", map[string]any{
		"name":    "empty.example",
		"origins": []string{"https://empty.example", "https://app.northpeak.example"},
	})
	kCKey, kCID := kC["key"].(string), kC["id"].(string)
	owner.must(200, "PATCH", gA+"/site-keys/"+id, map[string]any{"chat_widget": true})
	if chat, _ := page("https://app.northpeak.example")["chat"].(map[string]any); chat["key"] != wExactKey {
		t.Fatalf("expected Brand A widget %q, got %v", wExactKey, chat)
	}
	wC := owner.must(201, "POST", "/v1/brands/"+brandC+"/support/chat-widgets", map[string]any{
		"enabled":         true,
		"allowed_origins": []string{"https://app.northpeak.example"},
	})
	wCID, wCKey := wC["id"].(string), wC["key"].(string)
	owner.must(200, "PATCH", "/v1/brands/"+brandC+"/site-keys/"+kCID, map[string]any{"chat_widget": true})
	code, out = sendSiteWidgets(t, e.h, "https://app.northpeak.example", kCKey)
	if chat, _ := out["chat"].(map[string]any); code != 200 || chat["key"] != wCKey {
		t.Fatalf("expected Brand C widget %q immediately, got %d %v", wCKey, code, out)
	}
	owner.must(200, "PATCH", "/v1/brands/"+brandC+"/support/chat-widgets/"+wCID, map[string]any{"enabled": false})
	code, out = sendSiteWidgets(t, e.h, "https://app.northpeak.example", kCKey)
	if code != 200 || out["chat"] != nil {
		t.Fatalf("expected no widgets for Brand C immediately after disable, got %d %v", code, out)
	}
	if chat, _ := page("https://app.northpeak.example")["chat"].(map[string]any); chat["key"] != wExactKey {
		t.Fatalf("expected Brand A widget %q unaffected, got %v", wExactKey, chat)
	}

	// GET /chat/{key}/widget.js sets Cross-Origin-Resource-Policy: cross-origin.
	req := httptest.NewRequest(http.MethodGet, "/chat/"+wBKey+"/widget.js", nil)
	rec := httptest.NewRecorder()
	e.h.ServeHTTP(rec, req)
	if rec.Code != 200 || rec.Header().Get("Cross-Origin-Resource-Policy") != "cross-origin" {
		t.Fatalf("widget.js CORP header: %d %q", rec.Code, rec.Header().Get("Cross-Origin-Resource-Policy"))
	}
}

func sendSiteWidgets(t *testing.T, h http.Handler, origin, key string) (int, map[string]any) {
	t.Helper()
	b, _ := json.Marshal(map[string]any{"key": key})
	req := httptest.NewRequest("POST", "/v1/site/widgets", strings.NewReader(string(b)))
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("Origin", origin)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Header().Get("Cache-Control") != "no-store" || rec.Header().Get("Set-Cookie") != "" {
		t.Fatalf("widget response should not cache or set cookies: %v", rec.Header())
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	return rec.Code, out
}

func TestSiteWidgetsIndependentOfEventQuota(t *testing.T) {
	q := &fakeQuota{refuse: map[string]bool{}}
	e := freshEnvWith(t, func(o *api.Options) { o.Quota = q })
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	brand := owner.must(201, "POST", base+"/brands", map[string]any{"name": "Northpeak"})["id"].(string)
	path := "/v1/brands/" + brand
	origin := "https://northpeak.example"
	k := owner.must(201, "POST", path+"/site-keys", map[string]any{"name": "Northpeak", "origins": []string{origin}})
	id, key := k["id"].(string), k["key"].(string)
	widget := owner.must(201, "POST", path+"/support/chat-widgets", map[string]any{"enabled": true, "allowed_origins": []string{origin}})
	owner.must(200, "PATCH", path+"/site-keys/"+id, map[string]any{"chat_widget": true})
	page := map[string]any{"type": "page", "anonymousId": "visitor", "context": map[string]any{"page": map[string]any{"url": origin + "/", "path": "/"}}}
	q.set(false, quota.TrackedEvents)
	if code, out := sendSite(t, e.h, origin, key, page); code != 402 {
		t.Fatalf("expected quota refusal: %d %v", code, out)
	}
	asked := len(q.asked)
	assertConfig := func() {
		t.Helper()
		code, out := sendSiteWidgets(t, e.h, origin, key)
		chat, _ := out["chat"].(map[string]any)
		if code != 200 || chat["key"] != widget["key"] {
			t.Fatalf("lost chat when analytics unavailable: %d %v", code, out)
		}
	}
	assertConfig()
	if len(q.asked) != asked {
		t.Fatal("functional config queried quota")
	}
	var events int
	if err := e.pool.QueryRow(t.Context(), `SELECT coalesce(sum(events),0) FROM site_key_days WHERE key_id=$1`, id).Scan(&events); err != nil || events != 0 {
		t.Fatalf("configuration tracked events: %d, %v", events, err)
	}
	q.set(false)
	if _, err := e.pool.Exec(t.Context(), `INSERT INTO site_key_days(key_id,workspace_id,day,events) VALUES($1,$2,current_date,250000) ON CONFLICT(key_id,day) DO UPDATE SET events=250000`, id, ws); err != nil {
		t.Fatal(err)
	}
	if code, out := sendSite(t, e.h, origin, key, page); code != 429 {
		t.Fatalf("expected daily cap: %d %v", code, out)
	}
	assertConfig()
	for _, bad := range []string{"", "null", "https://unlisted.example"} {
		if code, out := sendSiteWidgets(t, e.h, bad, key); code != 403 {
			t.Fatalf("origin %q was not rejected: %d %v", bad, code, out)
		}
	}
	if code, out := sendSiteWidgets(t, e.h, origin, "ofk_test_not_a_real_key"); code != 401 {
		t.Fatalf("unknown key: %d %v", code, out)
	}
	// CORS and key revocation also apply to the independent configuration.
	req := httptest.NewRequest("OPTIONS", "/v1/site/widgets", nil)
	rec := httptest.NewRecorder()
	e.h.ServeHTTP(rec, req)
	if rec.Code != 204 || rec.Header().Get("Access-Control-Allow-Origin") != "*" {
		t.Fatalf("widget config CORS: %d %v", rec.Code, rec.Header())
	}
	owner.must(204, "DELETE", path+"/site-keys/"+id, nil)
	if code, out := sendSiteWidgets(t, e.h, origin, key); code != 401 {
		t.Fatalf("revoked key still resolves widget: %d %v", code, out)
	}

}
