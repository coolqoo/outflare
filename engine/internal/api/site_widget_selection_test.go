package api_test

import "testing"

func TestSiteChatWidgetRequiresMatchingOrigins(t *testing.T) {
	e := freshEnv(t)
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	brand := owner.must(201, "POST", base+"/brands", map[string]any{"name": "Northpeak", "website": "https://northpeak.example"})["id"].(string)
	b := "/v1/brands/" + brand
	wild := owner.must(201, "POST", b+"/support/chat-widgets", map[string]any{"enabled": true, "allowed_origins": []string{"northpeak.example"}})
	exact := owner.must(201, "POST", b+"/support/chat-widgets", map[string]any{"enabled": true, "allowed_origins": []string{"https://app.northpeak.example"}})
	k := owner.must(201, "POST", b+"/site-keys", map[string]any{"name": "website", "origins": []string{"https://harbor.example"}})
	p := b + "/site-keys/" + k["id"].(string)
	if k["chat_widget_key"] != "" {
		t.Fatalf("unrelated widget reported as matching: %v", k)
	}
	owner.must(400, "PATCH", p, map[string]any{"chat_widget": true})
	k = owner.must(200, "PATCH", p, map[string]any{"origins": []string{"https://app.northpeak.example"}, "chat_widget": true})
	if k["chat_widget_key"] != exact["key"] || k["chat_widget"] != true {
		t.Fatalf("expected exact origin to win over earlier wildcard, got %v", k)
	}
	owner.must(400, "PATCH", p, map[string]any{"origins": []string{"https://harbor.example"}})
	// Updating the widget allowlists must not permanently strand an enabled
	// site key: it now has no matching widget but can still be edited and disabled.
	owner.must(200, "PATCH", b+"/support/chat-widgets/"+wild["id"].(string), map[string]any{"enabled": false})
	owner.must(200, "PATCH", b+"/support/chat-widgets/"+exact["id"].(string), map[string]any{"allowed_origins": []string{"https://docs.northpeak.example"}})
	k = owner.must(200, "PATCH", p, map[string]any{"name": "renamed"})
	if k["chat_widget_key"] != "" || k["chat_widget"] != true {
		t.Fatalf("expected stale switch to stay on with no matching widget, got %v", k)
	}
	k = owner.must(200, "PATCH", p, map[string]any{"chat_widget": false})
	if k["chat_widget_key"] != "" || k["chat_widget"] != false {
		t.Fatalf("expected stale switch to be switchable off, got %v", k)
	}
	owner.must(400, "PATCH", p, map[string]any{"chat_widget": true})
}
