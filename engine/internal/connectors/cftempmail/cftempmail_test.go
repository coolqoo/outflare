package cftempmail

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	c "github.com/outflareai/outflare/engine/internal/connectors"
)

func TestReader(t *testing.T) {
	const id = "22222222-2222-4222-8222-222222222222"
	const recipient = "info+support@example.com"
	creds := c.Creds{"origin": "https://mail.example.com", "api_key": "cf_test_dummy"}
	ctx := context.Background()
	calls := 0
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer cf_test_dummy" {
			t.Fatal("unexpected method or credential")
		}
		switch r.URL.Path {
		case "/api/emails":
			if r.URL.Query().Get("pageSize") != "20" || r.URL.Query().Get("to_address") != recipient || r.URL.Query().Get("includeTotal") != "0" || r.URL.Query().Has("page") || r.URL.Query().Has("address") {
				t.Error("unexpected pagination")
			}
			fmt.Fprintf(w, `{"page":1,"pageSize":20,"total":1,"totalPages":1,"hasMore":false,"nextCursor":null,"items":[{"id":%q,"address":"forwarder@cf-inbox.example.net","toAddress":"info+support@example.com","subject":"Hello","receivedAt":"2026-01-01T00:00:00Z"}]}`, id)
		case "/api/emails/" + id:
			fmt.Fprintf(w, `{"id":%q,"address":"forwarder@cf-inbox.example.net","toAddress":"info+support@example.com","textBody":"Plain text","htmlBody":"other"}`, id)
		default:
			w.WriteHeader(401)
			fmt.Fprint(w, "provider-private-error")
		}
	}))
	defer origin.Close()
	cl := &c.Client{BaseURLs: map[string]string{ID: origin.URL}}
	v := Connector{}
	p, e := v.ListIncremental(ctx, cl, creds, recipient, nil, "", 20)
	if e != nil || len(p.Items) != 1 || p.Items[0].ID != id || p.Items[0].To != recipient {
		t.Fatalf("unexpected list: %v", e)
	}
	d, e := v.Read(ctx, cl, creds, id)
	if e != nil || d.Text == nil || *d.Text != "Plain text" || d.To != recipient {
		t.Fatalf("unexpected detail: %v", e)
	}
	_, e = v.Read(ctx, cl, creds, "other")
	if c.KindOf(e) != c.ErrAuth || strings.Contains(e.Error(), "provider-private-error") {
		t.Fatal("unredacted Worker error")
	}
	if calls != 3 {
		t.Fatal("unexpected provider calls")
	}
}
func TestWorkerOriginAndRedirectPolicy(t *testing.T) {
	for _, u := range []string{"http://mail.example.com", "https://example.com/path", "https://user@example.com", "https://example.com:8443", "https://example.com/?token=value"} {
		if _, e := workerOrigin(u); e == nil {
			t.Error("expected bare public HTTPS origin")
		}
	}
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("unexpected redirect followed") }))
	defer target.Close()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, target.URL, http.StatusFound) }))
	defer origin.Close()
	_, e := (Connector{}).Test(context.Background(), &c.Client{BaseURLs: map[string]string{ID: origin.URL}}, c.Creds{"origin": "https://mail.example.com", "api_key": "cf_test_dummy"})
	if c.KindOf(e) != c.ErrUnavailable {
		t.Fatal("redirect wasn't refused")
	}
}
