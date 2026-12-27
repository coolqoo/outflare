package api

import (
	"encoding/json"
	"os/exec"
	"reflect"
	"testing"
)

type widgetRun struct {
	Scripts    []string
	Stored     map[string]string
	WidgetAsks int
}

func runWidgets(t *testing.T, opts map[string]any) widgetRun {
	t.Helper()
	node, err := exec.LookPath("node")
	if err != nil {
		t.Skip("node not installed")
	}
	opts["href"] = "https://northpeak.example/pricing"
	opts["loaded"] = true
	b, _ := json.Marshal(opts)
	out, err := exec.Command(node, "testdata/run_site.mjs", "site.js", string(b)).CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	var got widgetRun
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	return got
}

func TestSiteWidgets(t *testing.T) {
	type obj = map[string]any
	const key = "ofw_AbCdEfGhIjKlMnOpQrStUv12"
	const loaderURL = "https://app.outflare.example/chat/" + key + "/widget.js"

	t.Run("loads fresh widget once without caching", func(t *testing.T) {
		got := runWidgets(t, obj{"widgets": obj{"chat": obj{"key": key}}})
		if !reflect.DeepEqual(got.Scripts, []string{loaderURL}) || got.WidgetAsks != 1 {
			t.Fatalf("scripts: %v requests: %d", got.Scripts, got.WidgetAsks)
		}
		if _, found := got.Stored["of_widgets"]; found {
			t.Fatal("cached widget selection")
		}
	})
	t.Run("loads independently of denied analytics requests", func(t *testing.T) {
		for _, status := range []int{402, 429, 500} {
			got := runWidgets(t, obj{"statuses": []int{status}, "widgets": obj{"chat": obj{"key": key}}})
			if !reflect.DeepEqual(got.Scripts, []string{loaderURL}) || got.WidgetAsks != 1 {
				t.Fatalf("status %d: scripts %v requests %d", status, got.Scripts, got.WidgetAsks)
			}
		}
	})

	t.Run("uses own-domain proxy path", func(t *testing.T) {
		got := runWidgets(t, obj{
			"scriptSrc": "https://northpeak.example/ofx/site.js",
			"widgets":   obj{"chat": obj{"key": key}},
		})
		want := []string{"https://northpeak.example/ofx/chat/" + key + "/widget.js"}
		if !reflect.DeepEqual(got.Scripts, want) {
			t.Fatalf("scripts: got %v, want %v", got.Scripts, want)
		}
	})

	t.Run("off", func(t *testing.T) {
		got := runWidgets(t, obj{"widgets": nil})
		if len(got.Scripts) != 0 {
			t.Fatalf("unexpected scripts loaded when off: %v", got.Scripts)
		}
		if _, exists := got.Stored["of_widgets"]; exists {
			t.Fatalf("unexpected cached of_widgets when off: %v", got.Stored)
		}
	})

	t.Run("never loads an old widget from storage", func(t *testing.T) {
		stored := obj{"of_widgets": `{"key":"ofk_test_not_a_real_key","chat":{"key":"` + key + `"}}`}
		for _, status := range []int{200, 401, 403, 429, 500} {
			got := runWidgets(t, obj{"stored": stored, "widgetStatus": status})
			if len(got.Scripts) != 0 {
				t.Fatalf("status %d loaded stale widget: %v", status, got.Scripts)
			}
		}
		next := "ofw_ZbCdEfGhIjKlMnOpQrStUv12"
		got := runWidgets(t, obj{"stored": stored, "widgets": obj{"chat": obj{"key": next}}})
		if !reflect.DeepEqual(got.Scripts, []string{"https://app.outflare.example/chat/" + next + "/widget.js"}) {
			t.Fatalf("loaded stale widget instead of current one: %v", got.Scripts)
		}
	})

	t.Run("data-widgets off", func(t *testing.T) {
		got := runWidgets(t, obj{
			"widgets":     obj{"chat": obj{"key": key}},
			"scriptAttrs": obj{"data-widgets": "off"},
		})
		if len(got.Scripts) != 0 || got.WidgetAsks != 0 {
			t.Fatalf("widget loaded with data-widgets off: %v", got.Scripts)
		}
	})

	t.Run("data-chat off", func(t *testing.T) {
		got := runWidgets(t, obj{
			"widgets":     obj{"chat": obj{"key": key}},
			"scriptAttrs": obj{"data-chat": "off"},
		})
		if len(got.Scripts) != 0 || got.WidgetAsks != 0 {
			t.Fatalf("widget loaded with data-chat off: %v", got.Scripts)
		}
	})

	t.Run("loads even when consent required", func(t *testing.T) {
		got := runWidgets(t, obj{
			"widgets": obj{"chat": obj{"key": key}},
			"consent": "required",
		})
		if !reflect.DeepEqual(got.Scripts, []string{loaderURL}) {
			t.Fatalf("widget should load without analytics/marketing consent: got %v", got.Scripts)
		}
	})

	t.Run("dedup via window.__outflareChat", func(t *testing.T) {
		got := runWidgets(t, obj{
			"widgets":      obj{"chat": obj{"key": key}},
			"outflareChat": true,
		})
		if len(got.Scripts) != 0 || got.WidgetAsks != 0 {
			t.Fatalf("loaded duplicate chat widget when window.__outflareChat set: %v", got.Scripts)
		}
	})

	t.Run("dedup via existing widget script tag", func(t *testing.T) {
		for _, src := range []string{
			"https://app.outflare.example/chat/" + key + "/widget.js?v=1",
			"https://app.outflare.example/chat/" + key + "/widget.js#chat",
			"chat/" + key + "/widget.js",
		} {
			got := runWidgets(t, obj{
				"widgets": obj{"chat": obj{"key": key}},
				"tags":    []obj{{"tag": "script", "src": src}},
			})
			if len(got.Scripts) != 0 || got.WidgetAsks != 0 {
				t.Fatalf("loaded duplicate chat widget when script tag %q already present: %v", src, got.Scripts)
			}
		}
	})

	t.Run("rejects malformed widget keys", func(t *testing.T) {
		for _, bad := range []string{
			"ofw_short",
			"ofw_AbCdEfGhIjKlMnOpQrStUv12\"><script>",
			"bad_AbCdEfGhIjKlMnOpQrStUv12",
			"../chat/ofw_AbCdEfGhIjKlMnOpQrStUv12",
		} {
			got := runWidgets(t, obj{"widgets": obj{"chat": obj{"key": bad}}})
			if len(got.Scripts) != 0 {
				t.Fatalf("accepted malformed key %q: %v", bad, got.Scripts)
			}
			if _, exists := got.Stored["of_widgets"]; exists {
				t.Fatalf("cached malformed key %q: %v", bad, got.Stored)
			}
		}
	})
}

func TestOriginsOverlapAndMatch(t *testing.T) {
	cases := []struct {
		a, b []string
		want bool
	}{
		{[]string{"https://*.example.com"}, []string{"https://app.example.com"}, true},
		{[]string{"https://*.example.com"}, []string{"https://example.com"}, true},
		{[]string{"https://*.example.com"}, []string{"https://*.app.example.com"}, true},
		{[]string{"https://*.example.com"}, []string{"https://*.example.com"}, true},
		{[]string{"https://app.example.com"}, []string{"https://*.example.com"}, true},
		{[]string{"https://*.example.com"}, []string{"https://notexample.com"}, false},
		{[]string{"https://*.example.com"}, []string{"http://app.example.com"}, false},
		{[]string{"https://*.example.com"}, []string{"https://app.example.com:8443"}, false},
		{[]string{"https://app.example.com"}, []string{"https://docs.example.com"}, false},
		{[]string{"http://localhost:3000"}, []string{"http://localhost:3000"}, true},
		{[]string{"http://localhost:3000/"}, []string{"http://localhost:3000"}, true},
		{[]string{"http://localhost:3000"}, []string{"http://localhost:4000"}, false},
		{[]string{"https://app.example.com."}, []string{"https://app.example.com/"}, true},
		{[]string{"https://*.example.com."}, []string{"https://app.example.com./"}, true},
	}
	for _, tc := range cases {
		if got := originsOverlap(tc.a, tc.b); got != tc.want {
			t.Errorf("originsOverlap(%v, %v) = %v, want %v", tc.a, tc.b, got, tc.want)
		}
	}

	widgets := []brandChatWidget{
		{id: "1", key: "ofw_111111111111111111111111", origins: []string{"https://*.northpeak.example"}},
		{id: "2", key: "ofw_222222222222222222222222", origins: []string{"https://app.northpeak.example"}},
		{id: "3", key: "ofw_333333333333333333333333", origins: []string{"http://localhost:3000"}},
	}
	if got := matchChatWidgetForOrigin(widgets, "https://app.northpeak.example"); got != "ofw_222222222222222222222222" {
		t.Fatalf("expected exact origin match to win over wildcard, got %q", got)
	}
	if got := matchChatWidgetForOrigin(widgets, "https://app.northpeak.example./"); got != "ofw_222222222222222222222222" {
		t.Fatalf("expected exact origin match with trailing dot and slash, got %q", got)
	}
	if got := matchChatWidgetForOrigin(widgets, "https://docs.northpeak.example"); got != "ofw_111111111111111111111111" {
		t.Fatalf("expected wildcard match, got %q", got)
	}
	if got := matchChatWidgetForOrigin(widgets, "http://localhost:3000/"); got != "ofw_333333333333333333333333" {
		t.Fatalf("expected localhost:3000 match, got %q", got)
	}
	if got := matchChatWidgetForOrigin(widgets, "http://localhost:4000"); got != "" {
		t.Fatalf("expected no match for different localhost port, got %q", got)
	}
	if got := matchChatWidgetForOrigin(widgets, "https://other.example"); got != "" {
		t.Fatalf("expected no match for non-matching origin, got %q", got)
	}
	if got := matchChatWidgetForOrigin(widgets, ""); got != "" {
		t.Fatalf("expected no match for empty origin, got %q", got)
	}
}
