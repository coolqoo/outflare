package api_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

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

	n := 0
	page := func(origin string) map[string]any {
		t.Helper()
		n++
		code, out := sendSite(t, e.h, origin, key, map[string]any{
			"type": "page", "anonymousId": "anon-ana-0001", "messageId": fmt.Sprintf("w%d", n),
			"context": map[string]any{"page": map[string]any{"url": origin + "/", "path": "/"}},
		})
		if code != 200 || out["accepted"] != 1.0 {
			t.Fatalf("page (%s): %d %v", origin, code, out)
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
	if out := page("https://northpeak.example"); out["widgets"] != nil {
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

	// Matching origin returns widgets.chat.key.
	out := page("https://docs.northpeak.example")
	wg, _ := out["widgets"].(map[string]any)
	chat, _ := wg["chat"].(map[string]any)
	if chat["key"] != wWildKey {
		t.Fatalf("expected wildcard widget %q, got %v", wWildKey, out)
	}

	// Add a second enabled widget for exact origin app.northpeak.example.
	// Exact origin must beat wildcard, and cache must invalidate immediately.
	wExact := owner.must(201, "POST", gA+"/support/chat-widgets", map[string]any{
		"enabled":         true,
		"allowed_origins": []string{"https://app.northpeak.example"},
	})
	wExactID, wExactKey := wExact["id"].(string), wExact["key"].(string)

	out = page("https://app.northpeak.example")
	if chat, _ := out["widgets"].(map[string]any)["chat"].(map[string]any); chat["key"] != wExactKey {
		t.Fatalf("expected exact widget %q over wildcard %q, got %v", wExactKey, wWildKey, out)
	}
	out = page("https://docs.northpeak.example")
	if chat, _ := out["widgets"].(map[string]any)["chat"].(map[string]any); chat["key"] != wWildKey {
		t.Fatalf("expected wildcard widget %q for docs origin, got %v", wWildKey, out)
	}

	// Non-matching Origin (even if allowed by site key's empty/other origins)
	// gets no widgets field.
	kAny := owner.must(201, "POST", gA+"/site-keys", map[string]any{"name": "open", "origins": []string{}})
	owner.must(200, "PATCH", gA+"/site-keys/"+kAny["id"].(string), map[string]any{"chat_widget": true})
	code, out := sendSite(t, e.h, "https://unlisted.example", kAny["key"].(string), map[string]any{
		"type": "page", "anonymousId": "anon-ana-0002", "messageId": "unlisted1",
		"context": map[string]any{"page": map[string]any{"url": "https://unlisted.example/", "path": "/"}},
	})
	if code != 200 || out["widgets"] != nil {
		t.Fatalf("non-matching origin should return no widgets: %d %v", code, out)
	}

	// Moving a site key with chat_widget on to a brand without an enabled widget fails.
	brandC := owner.must(201, "POST", base+"/brands", map[string]any{"name": "Empty", "website": "https://empty.example"})["id"].(string)
	owner.must(400, "PATCH", gA+"/site-keys/"+id, map[string]any{"brand_id": brandC})

	// Disabling the exact widget invalidates widgetCache immediately (falls back to wildcard).
	owner.must(200, "PATCH", gA+"/support/chat-widgets/"+wExactID, map[string]any{"enabled": false})
	out = page("https://app.northpeak.example")
	if chat, _ := out["widgets"].(map[string]any)["chat"].(map[string]any); chat["key"] != wWildKey {
		t.Fatalf("expected immediate fallback to wildcard %q after disabling exact widget, got %v", wWildKey, out)
	}

	// Deleting the wildcard widget invalidates widgetCache immediately (returns no widgets).
	owner.must(204, "DELETE", gA+"/support/chat-widgets/"+wWildID, nil)
	if out := page("https://app.northpeak.example"); out["widgets"] != nil {
		t.Fatalf("expected no widgets immediately after delete, got %v", out)
	}

	// Turning chat_widget off stops returning widgets even when a widget is enabled again.
	owner.must(200, "PATCH", gA+"/support/chat-widgets/"+wExactID, map[string]any{"enabled": true})
	owner.must(200, "PATCH", gA+"/site-keys/"+id, map[string]any{"chat_widget": false})
	if out := page("https://app.northpeak.example"); out["widgets"] != nil {
		t.Fatalf("expected no widgets after turning chat_widget off, got %v", out)
	}

	// Brand routes do not permit moving a chat widget across brands (the
	// retired workspace route returns 410 in production).
	owner.must(400, "PATCH", gA+"/support/chat-widgets/"+wExactID, map[string]any{"brand_id": brandC})

	// Creating/enabling/disabling a widget on Brand C does not affect Brand A's cache.
	kC := owner.must(201, "POST", "/v1/brands/"+brandC+"/site-keys", map[string]any{
		"name":    "empty.example",
		"origins": []string{"https://empty.example", "https://app.northpeak.example"},
	})
	kCKey, kCID := kC["key"].(string), kC["id"].(string)
	owner.must(200, "PATCH", gA+"/site-keys/"+id, map[string]any{"chat_widget": true})
	if chat, _ := page("https://app.northpeak.example")["widgets"].(map[string]any)["chat"].(map[string]any); chat["key"] != wExactKey {
		t.Fatalf("expected Brand A widget %q, got %v", wExactKey, chat)
	}
	wC := owner.must(201, "POST", "/v1/brands/"+brandC+"/support/chat-widgets", map[string]any{
		"enabled":         true,
		"allowed_origins": []string{"https://app.northpeak.example"},
	})
	wCID, wCKey := wC["id"].(string), wC["key"].(string)
	owner.must(200, "PATCH", "/v1/brands/"+brandC+"/site-keys/"+kCID, map[string]any{"chat_widget": true})
	code, out = sendSite(t, e.h, "https://app.northpeak.example", kCKey, map[string]any{
		"type": "page", "anonymousId": "anon-ana-0003", "messageId": "brandc1",
		"context": map[string]any{"page": map[string]any{"url": "https://app.northpeak.example/", "path": "/"}},
	})
	if chat, _ := out["widgets"].(map[string]any)["chat"].(map[string]any); code != 200 || chat["key"] != wCKey {
		t.Fatalf("expected Brand C widget %q immediately, got %d %v", wCKey, code, out)
	}
	owner.must(200, "PATCH", "/v1/brands/"+brandC+"/support/chat-widgets/"+wCID, map[string]any{"enabled": false})
	code, out = sendSite(t, e.h, "https://app.northpeak.example", kCKey, map[string]any{
		"type": "page", "anonymousId": "anon-ana-0003", "messageId": "brandc2",
		"context": map[string]any{"page": map[string]any{"url": "https://app.northpeak.example/", "path": "/"}},
	})
	if code != 200 || out["widgets"] != nil {
		t.Fatalf("expected no widgets for Brand C immediately after disable, got %d %v", code, out)
	}
	if chat, _ := page("https://app.northpeak.example")["widgets"].(map[string]any)["chat"].(map[string]any); chat["key"] != wExactKey {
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
