package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/outflareai/outflare/engine/internal/connectors/cftempmail"
)

func TestCFTempMailInbox(t *testing.T) {
	ctx := context.Background()
	e := freshEnv(t)
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	brand := owner.must(201, "POST", base+"/brands", map[string]any{"name": "Support team", "handle": "support-team"})["id"].(string)
	other := owner.must(201, "POST", base+"/brands", map[string]any{"name": "Other team", "handle": "other-team"})["id"].(string)
	const first = "11111111-1111-4111-8111-111111111111"
	const second = "22222222-2222-4222-8222-222222222222"
	const third = "33333333-3333-4333-8333-333333333333"
	const addr = "ana@send-acme.test"
	const to = "Named user <wrong@example.com>"
	row := func(id, address string) map[string]any {
		return map[string]any{"id": id, "address": address, "toAddress": to, "sender": "Ana <ana@example.com>", "subject": "New request", "receivedAt": "2025-01-01T00:00:00Z", "isRead": false, "htmlBody": "<p>Hello <b>team</b></p>", "verificationLink": "should not appear"}
	}
	var reads, details atomic.Int32
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer cf_test_secret" {
			t.Error("unexpected Worker method/authorization")
		}
		switch r.URL.Path {
		case "/api/emails":
			q := r.URL.Query()
			if q.Has("to_address") {
				t.Error("display To cannot select this mailbox")
			}
			if q.Get("pageSize") == "1" {
				fmt.Fprint(w, `{"page":1,"pageSize":1,"totalPages":1,"items":[]}`)
				return
			}
			switch q.Get("page") {
			case "1":
				json.NewEncoder(w).Encode(map[string]any{"page": 1, "pageSize": 20, "totalPages": 3, "items": []any{row(first, addr), row(second, "wrong@example.com")}})
			case "2":
				json.NewEncoder(w).Encode(map[string]any{"page": 2, "pageSize": 20, "totalPages": 3, "items": []any{row(third, addr)}})
			case "3":
				fmt.Fprint(w, `{"page":3,"pageSize":20,"totalPages":3,"items":[]}`)
			default:
				t.Error("unexpected page")
			}
		case "/api/emails/" + first:
			details.Add(1)
			json.NewEncoder(w).Encode(row(first, addr))
		case "/api/emails/" + third:
			details.Add(1)
			json.NewEncoder(w).Encode(row(third, "wrong@example.com"))
		default:
			t.Error("unexpected detail outside envelope")
			w.WriteHeader(404)
		}
	}))
	defer worker.Close()
	e.integrations.Client.BaseURLs[cftempmail.ID] = worker.URL
	it := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": cftempmail.ID, "brand_id": brand, "credentials": map[string]string{"origin": "https://mail.example.com", "api_key": "cf_test_secret"}})["id"].(string)
	path := base + "/cf-temp-mail/" + it + "/mailboxes"
	bind := map[string]any{"brand_id": brand, "recipient": addr}
	owner.must(409, "POST", path, map[string]any{"brand_id": other, "recipient": addr})
	restricted, _ := joinAs(t, owner, ws, "op@acme.example", map[string]any{"role": "operator"})
	restricted.must(403, "POST", path, bind)
	token := owner.must(201, "POST", base+"/api-tokens", map[string]any{"name": "admin tool", "scopes": []string{"mailboxes.manage", "inbox.read"}})["token"].(string)
	agent := &client{t: t, h: e.h, bearer: token}
	agent.must(403, "POST", path, bind)
	mailbox := owner.must(201, "POST", path, bind)["mailbox_id"].(string)
	owner.must(409, "POST", path, bind)
	run := func(want int) {
		t.Helper()
		n, err := e.sync.Sync(ctx, ws, mailbox)
		if n != want || err != nil {
			t.Fatalf("sync %d != %d, %v", n, want, err)
		}
	}
	run(1)
	if details.Load() != 2 {
		t.Fatalf("details %d", details.Load())
	}
	inbox := "/v1/brands/" + brand + "/inbox"
	list := agent.must(200, "GET", inbox+"?kind=other&source=cf_temp_mail", nil)["data"].([]any)
	if len(list) != 1 {
		t.Fatalf("got %d normal Inbox records", len(list))
	}
	v := list[0].(map[string]any)
	msg := v["id"].(string)
	if v["body"] != "Hello team" || v["from"] != "ana@example.com" || v["to"] != addr || v["lead_id"] != nil || v["read"] != false {
		t.Fatal("incorrect normal Inbox projection")
	}
	otherList := owner.must(200, "GET", "/v1/brands/"+other+"/inbox?kind=all", nil)["data"].([]any)
	if len(otherList) != 0 {
		t.Fatal("unrelated brand had mail")
	}
	owner.must(404, "GET", "/v1/brands/"+other+"/inbox/"+msg, nil)
	agent.must(200, "GET", inbox+"/"+msg, nil)
	restricted.must(200, "PATCH", inbox+"/"+msg, map[string]any{"read": true, "done": true, "tags": []string{"fixture"}})
	before := reads.Load()
	owner.must(409, "POST", inbox+"/"+msg+"/reply", map[string]any{"body": "no transport"})
	if reads.Load() != before {
		t.Fatal("reply attempted provider call")
	}
	run(0)
	if details.Load() != 2 {
		t.Fatal("deduped mail was fetched again")
	}
	after := owner.must(200, "GET", inbox+"?kind=all&status=done", nil)["data"].([]any)
	if len(after) != 1 || after[0].(map[string]any)["read"] != true {
		t.Fatal("subsequent sync overwrote local triage")
	}
	owner.must(200, "PATCH", base+"/mailboxes/"+mailbox, map[string]any{"status": "paused"})
	before = reads.Load()
	run(0)
	if reads.Load() != before {
		t.Fatal("paused mailbox accessed provider")
	}
	owner.must(200, "PATCH", base+"/mailboxes/"+mailbox, map[string]any{"status": "active"})
	owner.must(200, "PATCH", base+"/integrations/"+it, map[string]any{"brand_id": other})
	before = reads.Load()
	run(0)
	if reads.Load() != before {
		t.Fatal("revoked binding accessed provider")
	}
	// A second provider knows the same address, but cannot adopt its CF
	// mailbox or bring sequencer replies/campaign state into that mailbox.
	eb := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": "emailbison", "credentials": map[string]string{"base_url": "https://send.acme.test", "api_key": "eb-replies"}})["id"].(string)
	owner.must(200, "POST", base+"/platforms/"+eb+"/sync", nil)
	var conflicts int
	if err := e.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM mailbox_platforms WHERE mailbox_id=$1)+(SELECT count(*) FROM mailbox_assignments WHERE mailbox_id=$1)+(SELECT count(*) FROM inbound_messages WHERE mailbox_id=$1 AND source <> 'cf_temp_mail')`, mailbox).Scan(&conflicts); err != nil || conflicts != 0 {
		t.Fatalf("sequencer adopted receive-only recipient: %d, %v", conflicts, err)
	}
	owner.must(409, "POST", base+"/mailboxes/"+mailbox+"/test-send", map[string]string{"to": "recipient@example.com", "subject": "fixture", "body": "no transport"})
	var sends int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM messages WHERE mailbox_id=$1`, mailbox).Scan(&sends); err != nil || sends != 0 {
		t.Fatal("receive-only mailbox produced outgoing mail")
	}
}
