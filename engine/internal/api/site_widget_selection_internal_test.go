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
