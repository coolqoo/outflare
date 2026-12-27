package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/outflareai/outflare/engine/internal/connectors/cftempmail"
	"github.com/outflareai/outflare/engine/internal/customers"
)

// Exercise the API, database and real queue/transport, not a real provider.
func TestCFSupportComposeEndToEnd(t *testing.T) {
	ctx := context.Background()
	e := freshEnv(t)
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	brand := func(handle string) string {
		return owner.must(201, "POST", base+"/brands", map[string]any{"name": handle, "handle": handle})["id"].(string)
	}
	a, b := brand("orchard"), brand("meadow")
	const sender = "help@receiver.example"
	const customer = "pat@customer.example"
	var sends atomic.Int32
	var publishIncoming atomic.Bool
	const rfc = "<out-01@receiver.example>"
	const ext = "83000000-1111-4111-8111-000000000001"
	detail := map[string]any{"id": ext, "address": "forwarded@example.com", "toAddress": sender, "sender": customer, "replyTo": customer, "subject": "Re: Original question", "textBody": "Thanks for your help", "messageId": "<incoming@customer.example>", "inReplyTo": rfc, "references": []string{rfc}, "receivedAt": "2026-12-23T12:00:00Z", "isRead": false}
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/emails":
			if r.Header.Get("Authorization") != "Bearer fixture-read" {
				t.Error("incorrect read auth")
			}
			items := []map[string]any{}
			if publishIncoming.Load() && r.URL.Query().Get("to_address") == sender {
				items = append(items, detail)
			}
			page, _ := strconv.Atoi(r.URL.Query().Get("page"))
			size, _ := strconv.Atoi(r.URL.Query().Get("pageSize"))
			if page == 0 {
				page = 1
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"page": page, "pageSize": size, "total": len(items), "totalPages": (len(items) + size - 1) / size, "hasMore": false, "nextCursor": nil, "items": items})
		case "/api/emails/" + ext:
			_ = json.NewEncoder(w).Encode(detail)
		case "/api/mail/config":
			if r.Header.Get("Authorization") != "Bearer fixture-read" {
				t.Error("config should only use read credential")
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"senders": []string{sender}})
		case "/api/send":
			if r.Method != "POST" || r.Header.Get("Authorization") != "Bearer fixture-send" || !strings.HasPrefix(r.Header.Get("Idempotency-Key"), "outflare-support:") {
				t.Error("incorrect Worker send headers")
			}
			var message cftempmail.SendRequest
			if err := json.NewDecoder(r.Body).Decode(&message); err != nil {
				t.Error(err)
			}
			if message.From != sender || len(message.To) != 1 || message.To[0] != customer || message.Subject != "Original question" || message.Text != "Plain service note" || message.InReplyTo != "" {
				t.Errorf("unexpected compose payload: %+v", message)
			}
			sends.Add(1)
			w.WriteHeader(202)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "submission-001", "status": "accepted", "providerId": "opaque-only", "messageId": rfc})
		default:
			http.NotFound(w, r)
		}
	}))
	defer worker.Close()
	e.integrations.Client.BaseURLs[cftempmail.ID] = worker.URL
	id := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": cftempmail.ID, "brand_id": a, "credentials": map[string]string{"origin": "https://worker.example.com", "api_key": "fixture-read", "send_key": "fixture-send"}})["id"].(string)
	box := owner.must(201, "POST", base+"/cf-temp-mail/"+id+"/mailboxes", map[string]any{"brand_id": a, "recipient": sender, "purpose": "support"})["mailbox_id"].(string)
	pathA := "/v1/brands/" + a + "/support/email"
	pathB := "/v1/brands/" + b + "/support/email"
	request := func(to string) map[string]any {
		return map[string]any{"mailbox_id": box, "to": to, "subject": "Original question", "body": "Plain service note", "request_id": "0ee0a901-2cd5-4544-bbb1-2f8119538e82"}
	}
	const foreign = "foreign@customer.example"
	const prospect = "prospect@customer.example"
	const oldContact = "historical@customer.example"
	err := pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
		for _, v := range []struct{ b, origin, to string }{{a, "first_party", customer}, {b, "first_party", foreign}, {a, "prospect", prospect}} {
			if _, err := customers.EnsurePeopleIn(ctx, tx, ws, v.b, v.origin, "product", []customers.Person{{Email: v.to}}); err != nil {
				return err
			}
		}
		// Legacy unscoped widget code could have put a foreign brand's
		// support-only person into this brand; an orphan record is insufficient.
		_, err := customers.EnsurePeopleIn(ctx, tx, ws, a, "first_party", "support", []customers.Person{{Email: oldContact}})
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	owner.must(409, "POST", pathA, request(customer)) // a read binding is not a grant
	owner.must(200, "PUT", base+"/mailboxes/"+box+"/cf-outbound", map[string]any{"enabled": true})
	for _, to := range []string{foreign, prospect, oldContact, "stranger@customer.example"} {
		owner.must(409, "POST", pathA, request(to))
	}
	owner.must(409, "POST", pathB, request(foreign)) // another brand's sender
	readToken := owner.must(201, "POST", base+"/api-tokens", map[string]any{"name": "Support reader", "scopes": []string{"inbox.read"}, "brand": a})["token"].(string)
	(&client{t: t, h: e.h, bearer: readToken}).must(403, "POST", pathA, request(customer))
	// Choosing an address for a one-off begins at the same human approval
	// boundary as other Outflare one-off emails, even with an agent run grant.
	agent, agentID := gatedAgent(t, owner, base, "Support agent", "inbox.manage")
	owner.must(201, "POST", base+"/action-grants", map[string]any{"token_id": agentID, "path": "**", "mode": "run"})
	held := agent.must(202, "POST", pathA, request(customer))
	if held["approval_required"] != true {
		t.Fatalf("agent-chosen recipient bypassed approval: %v", held)
	}

	cross := *owner
	cross.header = map[string]string{"Sec-Fetch-Site": "cross-site"}
	cross.must(403, "POST", pathA, request(customer))
	invalid := request(customer)
	invalid["subject"] = strings.Repeat("😀", 128)
	owner.must(400, "POST", pathA, invalid)
	owner.must(400, "POST", pathA, request("Bad Name <pat@customer.example>"))
	// Two simultaneous submissions of the same user intent return the exact
	// same local rows, even before any job has reached a provider.
	type response struct {
		status int
		out    map[string]any
	}
	ch := make(chan response, 2)
	for n := 0; n < 2; n++ {
		c := *owner
		go func() { status, out := c.do("POST", pathA, request(customer)); ch <- response{status, out} }()
	}
	first, again := <-ch, <-ch
	if first.status != 201 || again.status != 201 || first.out["conversation_id"] != again.out["conversation_id"] || first.out["message_id"] != again.out["message_id"] {
		t.Fatalf("compose replay mismatch: %v / %v", first, again)
	}
	conv, mid := first.out["conversation_id"].(string), first.out["message_id"].(string)
	changed := request(customer)
	changed["body"] = "Changed intent"
	owner.must(409, "POST", pathA, changed)
	if sends.Load() != 0 {
		t.Fatal("compose/probe synchronously sent mail")
	}
	e.runJobs(t)
	until := time.Now().Add(10 * time.Second)
	for {
		var status, msgID string
		if err := e.pool.QueryRow(ctx, "SELECT status,message_id FROM support_messages WHERE id=$1", mid).Scan(&status, &msgID); err != nil {
			t.Fatal(err)
		}
		if status == "sent" {
			if strings.Trim(msgID, "<>") != strings.Trim(rfc, "<>") {
				t.Fatalf("stored RFC Message-ID = %q", msgID)
			}
			break
		}
		if time.Now().After(until) {
			t.Fatalf("message did not become accepted, status=%q", status)
		}
		time.Sleep(25 * time.Millisecond)
	}
	publishIncoming.Store(true)
	if _, err := e.sync.Sync(ctx, ws, box); err != nil {
		t.Fatal(err)
	}
	var threaded bool
	if err := e.pool.QueryRow(ctx, "SELECT EXISTS(SELECT FROM support_messages WHERE workspace_id=$1 AND conversation_id=$2 AND kind='in' AND body='Thanks for your help')", ws, conv).Scan(&threaded); err != nil || !threaded {
		t.Fatalf("customer reply did not return to the original conversation: %v", err)
	}
	if sends.Load() != 1 {
		t.Fatalf("one intended email caused %d Worker submissions", sends.Load())
	}
	owner.must(200, "PUT", base+"/mailboxes/"+box+"/cf-outbound", map[string]any{"enabled": false})
	replay := owner.must(201, "POST", pathA, request(customer))
	if replay["message_id"] != mid {
		t.Fatal("lost original result after disabling sender")
	}
}
