package api

import "testing"

func TestSiteChatWidgetKeyRepresentative(t *testing.T) {
	wild := brandChatWidget{key: "ofw_111111111111111111111111", origins: []string{"https://*.northpeak.example"}}
	exact := brandChatWidget{key: "ofw_222222222222222222222222", origins: []string{"https://app.northpeak.example"}}
	widgets := []brandChatWidget{wild, exact}
	for _, tc := range []struct {
		name    string
		origins []string
		want    string
	}{
		{"disjoint", []string{"https://harbor.example"}, ""},
		{"exact beats older wildcard", []string{"https://app.northpeak.example"}, exact.key},
		{"default wildcard", []string{"https://northpeak.example"}, wild.key},
		{"multiple origins", []string{"https://harbor.example", "https://app.northpeak.example"}, wild.key},
		{"wildcard site", []string{"https://*.northpeak.example"}, wild.key},
		{"unrestricted site", nil, wild.key},
		{"no matching port", []string{"https://app.northpeak.example:8443"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := siteChatWidgetKey(widgets, tc.origins); got != tc.want {
				t.Fatalf("site origins %v: got %q want %q", tc.origins, got, tc.want)
			}
		})
	}
}

func TestSiteChatWidgetDefaultPorts(t *testing.T) {
	for _, tc := range []struct {
		name, pattern, origin string
		want                  bool
	}{
		{"HTTPS default", "https://shop.example:443", "https://shop.example", true},
		{"explicit visitor default", "https://shop.example", "https://shop.example:443", true},
		{"local HTTP default", "http://localhost:80", "http://localhost", true},
		{"HTTPS custom port", "https://shop.example:8443", "https://shop.example", false},
		{"HTTPS default not custom", "https://shop.example:443", "https://shop.example:8443", false},
		{"HTTP custom port", "http://localhost:8080", "http://localhost:80", false},
		{"HTTP not HTTPS", "http://localhost:80", "https://localhost", false},
		{"wildcard site default", "https://*.shop.example", "https://app.shop.example:443", true},
		{"wildcard site not custom", "https://*.shop.example", "https://app.shop.example:8443", false},
		{"non-origin path", "https://shop.example", "https://shop.example/path", false},
		{"non-origin userinfo", "https://shop.example", "https://user@shop.example", false},
		{"non-origin query", "https://shop.example", "https://shop.example?x=1", false},
		{"non-origin fragment", "https://shop.example", "https://shop.example#", false},
		{"non-origin scheme", "https://shop.example", "ftp://shop.example", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			widget := brandChatWidget{key: "ofw_111111111111111111111111", origins: []string{tc.pattern}}
			if got := matchChatWidgetForOrigin([]brandChatWidget{widget}, tc.origin) != ""; got != tc.want {
				t.Fatalf("runtime match %v want %v", got, tc.want)
			}
			if got := originsOverlap(widget.origins, []string{tc.origin}); got != tc.want {
				t.Fatalf("management overlap %v want %v", got, tc.want)
			}
		})
	}
}
