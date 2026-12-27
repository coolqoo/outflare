package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"github.com/outflareai/outflare/engine/internal/connectors/cftempmail"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestCFTempMailSupport(t *testing.T) {
	ctx := context.Background()
	e := freshEnv(t)
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	mkBrand := func(handle string) string {
		return owner.must(201, "POST", base+"/brands", map[string]any{"name": handle, "handle": handle})["id"].(string)
	}
	a, b := mkBrand("alpine"), mkBrand("brook")
	const addrA = "Inbox+a@receiver.example"
	const addrB = "inbox+b@receiver.example"
	rows := []map[string]any{}
	add := func(n int, to, sub string) {
		rows = append(rows, map[string]any{"id": fmt.Sprintf("00000000-0000-4000-8000-%012d", n), "address": "forwarded@example.com", "toAddress": to, "sender": "One Person <writer@example.test>", "subject": sub, "textBody": "Support fixture", "receivedAt": time.Now().UTC().Format(time.RFC3339Nano), "isRead": false})
	}
	add(1, addrA, "Already in regular Inbox")
	var hits atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer fixture" {
			t.Error("unexpected Worker request")
			w.WriteHeader(400)
			return
		}
		if r.URL.Path == "/api/emails" {
			q := r.URL.Query()
			size := 20
			items := []map[string]any{}
			if q.Get("pageSize") == "1" {
				size = 1
				items = []map[string]any{}
			} else if to := q.Get("to_address"); to != addrA && to != addrB {
				t.Error("missing or incorrect bound To address")
			} else {
				for _, row := range rows {
					if row["toAddress"] == to {
						items = append(items, row)
					}
				}
			}
			json.NewEncoder(w).Encode(map[string]any{"page": 1, "pageSize": size, "total": len(items), "totalPages": (len(items) + size - 1) / size, "hasMore": false, "nextCursor": nil, "items": items})
			return
		}
		for _, v := range rows {
			if r.URL.Path == "/api/emails/"+v["id"].(string) {
				json.NewEncoder(w).Encode(v)
				return
			}
		}
		t.Error("unexpected Worker path")
		w.WriteHeader(404)
	}))
	defer server.Close()
	e.integrations.Client.BaseURLs[cftempmail.ID] = server.URL
	// Existing single-brand grant stays private until the admin shares this SAME
	// connection in place. No second key or request for credentials is necessary.
	worker := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": cftempmail.ID, "brand_id": a, "credentials": map[string]string{"origin": "https://mail.example.com", "api_key": "fixture"}})["id"].(string)
	path := base + "/cf-temp-mail/" + worker + "/mailboxes"
	box := func(brand, recipient, purpose string) map[string]any {
		return map[string]any{"brand_id": brand, "recipient": recipient, "purpose": purpose}
	}
	owner.must(409, "POST", path, box(b, addrB, "support"))
	ma := owner.must(201, "POST", path, box(a, addrA, "outreach"))["mailbox_id"].(string)
	run := func(m string, n int) {
		t.Helper()
		actual, err := e.sync.Sync(ctx, ws, m)
		if actual != n || err != nil {
			t.Fatalf("sync got %d, want %d: %v", actual, n, err)
		}
	}
	run(ma, 1)
	owner.must(200, "PATCH", base+"/integrations/"+worker, map[string]any{"brand_kind": "shared", "brand_id": nil, "brand_ids": []string{a, b}})
	mb := owner.must(201, "POST", path, box(b, addrB, "support"))["mailbox_id"].(string)
	owner.must(409, "POST", path, box(b, "inbox+a@receiver.example", "support"))
	switchURL := base + "/support/mailboxes/" + ma
	list := owner.must(200, "GET", base+"/mailboxes?brand=alpine", nil)["data"].([]any)
	if len(list) != 1 || list[0].(map[string]any)["cf_support_eligible"] != true {
		t.Fatalf("native selector missing valid bound recipient: %v", list)
	}
	owner.must(200, "PUT", switchURL, nil)
	add(2, addrA, "Question")
	add(3, addrB, "Question")
	run(ma, 1)
	run(mb, 1)
	run(ma, 0)
	run(mb, 0)
	collection := func(brand string) string { return "/v1/brands/" + brand + "/support/conversations" }
	getOne := func(person *client, brand string) map[string]any {
		t.Helper()
		v := person.must(200, "GET", collection(brand), nil)["data"].([]any)
		if len(v) != 1 {
			t.Fatalf("wrong native Support list: %v", v)
		}
		return v[0].(map[string]any)
	}
	token := owner.must(201, "POST", base+"/api-tokens", map[string]any{"name": "Alpine support reader", "scopes": []string{"inbox.read"}, "brand": a})["token"].(string)
	bot := &client{t: t, h: e.h, bearer: token}
	ca, cb := getOne(bot, a), getOne(owner, b)
	if ca["receive_only"] != true || ca["record_id"] == cb["record_id"] || ca["mailbox_id"] != ma || cb["mailbox_id"] != mb {
		t.Fatalf("support mapping/contacts not isolated: %v / %v", ca, cb)
	}
	idA, idB := ca["id"].(string), cb["id"].(string)
	bot.must(404, "GET", collection(a)+"/"+idB, nil)
	for _, entry := range []struct {
		brand string
		conv  map[string]any
	}{{a, ca}, {b, cb}} {
		var x bool
		if err := e.pool.QueryRow(ctx, `SELECT EXISTS(SELECT FROM records WHERE id=$1 AND brand_id=$2)`, entry.conv["record_id"], entry.brand).Scan(&x); err != nil || !x {
			t.Fatalf("wrong native contact owner: %v", err)
		}
	}
	owner.must(201, "POST", collection(a)+"/"+idA+"/notes", map[string]any{"body": "Internal triage note"})
	before := hits.Load()
	owner.must(409, "POST", collection(a)+"/"+idA+"/replies", map[string]any{"body": "No sender"})
	if hits.Load() != before {
		t.Fatal("attempted Worker send")
	}
	// Deselecting A does not refile its support messages; A's previously unseen
	// events now go into the regular inbox. Its private note/history remain.
	owner.must(204, "DELETE", switchURL, nil)
	add(4, addrA, "Back in regular Inbox")
	run(ma, 1)
	run(ma, 0)
	if len(owner.must(200, "GET", collection(a)+"/"+idA, nil)["messages"].([]any)) != 2 {
		t.Fatal("lost historical support message/note")
	}
	owner.must(200, "PATCH", base+"/integrations/"+worker, map[string]any{"brand_ids": []string{b}})
	before = hits.Load()
	run(ma, 0)
	if hits.Load() != before {
		t.Fatal("revoked grant consulted Worker")
	}
	owner.must(409, "PUT", switchURL, nil)
	add(5, addrB, "Second B request")
	run(mb, 1)
	var sales, support, out int
	err := e.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM inbound_messages WHERE integration_id=$1),(SELECT count(*) FROM support_messages m JOIN mailboxes b ON b.id=m.mailbox_id WHERE b.integration_id=$1 AND m.kind='in'),(SELECT count(*) FROM support_messages m JOIN mailboxes b ON b.id=m.mailbox_id WHERE b.integration_id=$1 AND m.kind='out')`, worker).Scan(&sales, &support, &out)
	if err != nil || sales != 2 || support != 3 || out != 0 {
		t.Fatalf("cross-route duplication/send: sales %d, support %d, out %d, err %v", sales, support, out, err)
	}
}
