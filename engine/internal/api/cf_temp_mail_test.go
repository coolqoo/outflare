package api_test

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/outflareai/outflare/engine/internal/connectors/cftempmail"
)

func TestCFTempMailInbox(t *testing.T) {
	e := freshEnv(t)
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	const msg = "11111111-1111-4111-8111-111111111111"
	var reads atomic.Int32
	wr := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer cf_test_secret" {
			t.Errorf("unexpected Worker request")
			w.WriteHeader(403)
			return
		}
		switch r.URL.Path {
		case "/api/emails":
			q := r.URL.Query()
			fmt.Fprintf(w, `{"page":%s,"pageSize":%s,"totalPages":1,"items":[]}`, q.Get("page"), q.Get("pageSize"))
		case "/api/emails/" + msg:
			fmt.Fprintf(w, `{"id":%q,"address":"team@example.com","toAddress":"Team <team@example.com>","sender":"ana@example.com","subject":"Hello","isRead":false,"receivedAt":"2026-01-01T00:00:00Z","textBody":null,"htmlBody":"<p>Hello from a <b>fixture</b></p>","verificationLink":"not returned"}`, msg)
		default:
			w.WriteHeader(404)
		}
	}))
	defer wr.Close()
	e.integrations.Client.BaseURLs[cftempmail.ID] = wr.URL
	it := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": cftempmail.ID, "credentials": map[string]string{"origin": "https://mail.example.com", "api_key": "cf_test_secret"}})
	path := base + "/cf-temp-mail/" + it["id"].(string) + "/messages"
	owner.must(200, "GET", path, nil)
	out := owner.must(200, "GET", path+"/"+msg, nil)
	serial, _ := json.Marshal(out)
	if out["textBody"] != "Hello from a fixture" || strings.Contains(string(serial), "not returned") || strings.Contains(string(serial), "htmlBody") {
		t.Fatal("unexpected message projection")
	}
	admin, _ := joinAs(t, owner, ws, "admin@acme.example", map[string]any{"role": "admin"})
	admin.must(200, "GET", path, nil)
	old := reads.Load()
	op, _ := joinAs(t, owner, ws, "op@acme.example", map[string]any{"role": "operator"})
	token := owner.must(201, "POST", base+"/api-tokens", map[string]any{"name": "agent", "scopes": []string{"inbox.read"}})["token"].(string)
	for _, c := range []*client{op, {t: t, h: e.h, bearer: token}} {
		c.must(403, "GET", path, nil)
		c.must(403, "GET", path+"/"+msg, nil)
	}
	owner.must(400, "GET", path+"?page=-1", nil)
	owner.must(404, "GET", path+"/bad-id", nil)
	if reads.Load() != old {
		t.Fatal("unexpected provider access")
	}
	owner.must(404, "GET", path+"/22222222-2222-4222-8222-222222222222", nil)
}
