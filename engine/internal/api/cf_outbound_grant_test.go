package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/outflareai/outflare/engine/internal/connectors/cftempmail"
)

func TestCFOutboundGrant(t *testing.T) {
	ctx := context.Background()
	e := freshEnv(t)
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	brand := owner.must(201, "POST", base+"/brands", map[string]string{"name": "Support", "handle": "service"})["id"].(string)
	other := owner.must(201, "POST", base+"/brands", map[string]string{"name": "Second", "handle": "second-brand"})["id"].(string)
	otherWS := owner.must(201, "POST", "/v1/workspaces", map[string]string{"name": "Unrelated workspace"})["id"].(string)
	// All traffic stays on this httptest server. Any send, including a
	// "test" message containing credentials or a real body, fails the test.
	var probe, route atomic.Int32
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer mock-read-only" {
			t.Error("expected a read-only route/list request")
			w.WriteHeader(403)
			return
		}
		switch r.URL.Path {
		case "/api/emails":
			fmt.Fprint(w, `{"page":1,"pageSize":1,"total":0,"totalPages":0,"hasMore":false,"nextCursor":null,"items":[]}`)
		case "/api/mail/config":
			probe.Add(1)
			switch route.Load() {
			case 0:
				w.WriteHeader(404) // old, receive-only Worker
			case 1:
				fmt.Fprint(w, `{"senders":["support@elsewhere.test"]}`)
			case 2:
				fmt.Fprint(w, `{"senders":["*@acme.test"]}`)
			default:
				http.Error(w, "mock-private-config", 503)
			}
		default:
			t.Errorf("unexpected Worker endpoint: %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(mock.Close)
	e.integrations.Client.BaseURLs[cftempmail.ID] = mock.URL
	const origin = "https://mail.example.com"
	creds := map[string]string{"origin": origin, "api_key": "mock-read-only"}
	intID := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": cftempmail.ID, "brand_id": brand, "credentials": creds})["id"].(string)
	bindPath := base + "/cf-temp-mail/" + intID + "/mailboxes"
	bind := func(brandID, email, purpose string) string {
		t.Helper()
		return owner.must(201, "POST", bindPath, map[string]string{"brand_id": brandID, "recipient": email, "purpose": purpose})["mailbox_id"].(string)
	}
	box := bind(brand, "support@acme.test", "support")
	cold := bind(brand, "outreach@acme.test", "outreach")
	url := func(id string) string { return base + "/mailboxes/" + id + "/cf-outbound" }
	on, off := map[string]bool{"enabled": true}, map[string]bool{"enabled": false}
	assertProbe := func(want int32) {
		t.Helper()
		if got := probe.Load(); got != want {
			t.Fatalf("read-only probe count %d, want %d", got, want)
		}
	}
	assertMailbox := func(path, box string, enabled, ready bool) {
		t.Helper()
		list := owner.must(200, "GET", path, nil)["data"].([]any)
		for _, v := range list {
			row := v.(map[string]any)
			if row["id"] != box {
				continue
			}
			if row["source"] != cftempmail.ID || row["cf_send_enabled"] != enabled || row["cf_send_ready"] != ready {
				t.Fatalf("mailbox flags: source=%s enabled=%v ready=%v, want %v/%v", row["source"], row["cf_send_enabled"], row["cf_send_ready"], enabled, ready)
			}
			return
		}
		t.Fatal("bound sender missing")
	}
	// Read internal generation IDs only in tests: the admin API deliberately
	// never exposes them as credentials or public authorization controls.
	readGrant := func() string {
		t.Helper()
		var grant string
		if err := e.pool.QueryRow(ctx, `SELECT COALESCE(send_grant_id::text,'') FROM cf_temp_mail_sync WHERE mailbox_id=$1`, box).Scan(&grant); err != nil {
			t.Fatal(err)
		}
		return grant
	}
	requireNewGrant := func(previous string) string {
		t.Helper()
		grant := readGrant()
		if grant == "" || grant == previous {
			t.Fatal("new authorization must have a new grant identity")
		}
		return grant
	}
	requireRevoked := func() {
		t.Helper()
		if readGrant() != "" {
			t.Fatal("revoked authorization retained its grant identity")
		}
	}
	adminList := base + "/mailboxes?brand=service"
	supportList := base + "/support/mailboxes?brand=service"
	assertMailbox(supportList, box, false, false)
	assertMailbox(adminList, box, false, false)
	requireRevoked()
	owner.must(400, "PUT", url(box), map[string]bool{})
	operator, _ := joinAs(t, owner, ws, "operator@acme.test", map[string]any{"role": "operator"})
	operator.must(403, "PUT", url(box), on)
	token := owner.must(201, "POST", base+"/api-tokens", map[string]any{"name": "mail admin", "scopes": []string{"mailboxes.manage", "inbox.manage"}})["token"].(string)
	(&client{t: t, h: e.h, bearer: token}).must(403, "PUT", url(box), on)
	crossSite := *owner
	crossSite.header = map[string]string{"Sec-Fetch-Site": "cross-site", "Origin": "https://unrelated.example"}
	crossSite.must(403, "PUT", url(box), on)
	owner.must(404, "PUT", "/v1/workspaces/"+otherWS+"/mailboxes/"+box+"/cf-outbound", on)
	owner.must(404, "PUT", "/v1/workspaces/"+otherWS+"/mailboxes/"+box+"/cf-outbound", off)
	owner.must(409, "PUT", url(cold), on)
	owner.must(409, "PUT", url(box), on) // valid read secret is not an implicit send secret
	assertProbe(0)
	creds["send_key"] = "mock-different-send-key"
	reconnect := func() {
		t.Helper()
		owner.must(200, "PATCH", base+"/integrations/"+intID, map[string]any{"credentials": creds})
	}
	reconnect()
	owner.must(409, "PUT", url(box), on)
	route.Store(1)
	owner.must(409, "PUT", url(box), on)
	assertProbe(2)
	route.Store(2)
	if r := owner.must(200, "PUT", url(box), on); r["enabled"] != true || len(r) != 1 {
		t.Fatal("unexpected grant response")
	}
	assertProbe(3)
	assertMailbox(supportList, box, true, true)
	assertMailbox(adminList, cold, false, false)
	var seen int
	if err := e.pool.QueryRow(ctx, `SELECT COUNT(*) FROM audit_events WHERE workspace_id=$1 AND target_id=$2 AND action='support.cf_sender_updated' AND data->>'enabled'='true'`, ws, box).Scan(&seen); err != nil || seen != 1 {
		t.Fatalf("no grant audit: %d %v", seen, err)
	}
	firstGrant := requireNewGrant("")
	owner.must(200, "PUT", url(box), on)
	if readGrant() != firstGrant {
		t.Fatal("idempotent enable changed the grant identity and invalidated queued replies")
	}
	assertProbe(4)
	// A paused/revoked connection can be disabled without looking up a key or
	// contacting the Worker; do not hide the grant when it is temporarily inert.
	if _, err := e.pool.Exec(ctx, `UPDATE integrations SET status='error' WHERE id=$1`, intID); err != nil {
		t.Fatal(err)
	}
	assertMailbox(supportList, box, true, false)
	route.Store(3)
	owner.must(200, "PUT", url(box), off)
	assertProbe(4)
	assertMailbox(supportList, box, false, false)
	requireRevoked()
	if _, err := e.pool.Exec(ctx, `UPDATE integrations SET status='connected' WHERE id=$1`, intID); err != nil {
		t.Fatal(err)
	}
	conflict := owner.must(409, "PUT", url(box), on)
	raw, _ := json.Marshal(conflict)
	if strings.Contains(string(raw), "mock-") {
		t.Fatal("leaked private Worker response or credential")
	}
	route.Store(2)
	owner.must(200, "PUT", url(box), on)
	afterDisable := requireNewGrant(firstGrant)
	// An address cannot re-acquire the grant by moving out of, then back into, Support.
	purposeURL := base + "/support/mailboxes/" + box
	owner.must(204, "DELETE", purposeURL, nil)
	assertMailbox(adminList, box, false, false)
	requireRevoked()
	owner.must(200, "PUT", purposeURL, nil)
	assertMailbox(supportList, box, false, false)
	requireRevoked()
	owner.must(200, "PUT", url(box), on)
	afterPurpose := requireNewGrant(afterDisable)
	// Exact sender only, even though the Worker advertises an entire domain.
	sibling := bind(brand, "second@acme.test", "support")
	assertMailbox(supportList, sibling, false, false)
	// Removing the brand from a shared Worker revokes the grant, even if the
	// administrator later re-shares the same Worker with that brand.
	share := func(ids []string) {
		t.Helper()
		owner.must(200, "PATCH", base+"/integrations/"+intID, map[string]any{"brand_id": nil, "brand_kind": "shared", "brand_ids": ids})
	}
	share([]string{brand, other})
	assertMailbox(supportList, box, true, true)
	share([]string{other})
	assertMailbox(supportList, box, false, false)
	requireRevoked()
	share([]string{brand, other})
	assertMailbox(supportList, box, false, false)
	requireRevoked()
	owner.must(200, "PUT", url(box), on)
	afterShare := requireNewGrant(afterPurpose)
	reconnect() // even a same-origin reconnect does not inherit the old sender grant
	assertMailbox(supportList, box, false, false)
	requireRevoked()
	owner.must(200, "PUT", url(box), on)
	requireNewGrant(afterShare)
	owner.must(200, "PUT", url(box), off)
	requireRevoked()
	if _, err := e.pool.Exec(ctx, `UPDATE workspaces SET test=true WHERE id=$1`, ws); err != nil {
		t.Fatal(err)
	}
	before := probe.Load()
	owner.must(409, "PUT", url(box), on)
	assertProbe(before)
	if _, err := e.pool.Exec(ctx, `UPDATE workspaces SET test=false WHERE id=$1`, ws); err != nil {
		t.Fatal(err)
	}
	creds["origin"] = "https://new-worker.example.com"
	reconnect()
	owner.must(409, "PUT", url(box), on) // old binding never sends to a different Worker
	assertProbe(before)
}
