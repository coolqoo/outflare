package api_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/jackc/pgx/v5"
	"github.com/outflareai/outflare/engine/internal/connectors/cftempmail"
	"github.com/outflareai/outflare/engine/internal/support"
)

// Exercise real Support APIs, polling, the job queue and PostgreSQL. The Worker's
// inbox, route check and send endpoint are all local fixtures; no provider mail.
func TestCFSupportDispatch(t *testing.T) {
	ctx := context.Background()
	e := freshEnv(t)
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	brand := owner.must(201, "POST", base+"/brands", map[string]string{"name": "Primary", "handle": "desk"})["id"].(string)
	brandAPI := "/v1/brands/" + brand + "/support"
	const boxAddr, readonlyAddr = "reply@desk.test", "older@desk.test"
	const person, from = "ana@customer.test", "notifier@customer.test"

	type posted struct {
		key string
		msg cftempmail.SendRequest
	}
	var mu sync.Mutex
	var incoming []map[string]any
	var sent []posted
	seen := map[string]cftempmail.SendRequest{}
	count := func() int { mu.Lock(); defer mu.Unlock(); return len(sent) }
	last := func() posted { mu.Lock(); defer mu.Unlock(); return sent[len(sent)-1] }
	add := func(to, author, replyTo, subject, rfc, parent string) {
		mu.Lock()
		defer mu.Unlock()
		rec := map[string]any{"id": fmt.Sprintf("00000000-0000-4000-8000-%012d", len(incoming)+1), "address": "forwarded@example.com", "toAddress": to, "sender": author,
			"subject": subject, "textBody": "customer question", "receivedAt": time.Now().UTC().Format(time.RFC3339Nano),
			"messageId": rfc, "replyTo": replyTo}
		if replyTo == "" {
			rec["replyTo"] = nil // older Worker rows
		}
		if parent != "" {
			rec["inReplyTo"], rec["references"] = parent, []string{parent}
		}
		incoming = append(incoming, rec)
	}
	worker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if r.Method == "POST" && r.URL.Path == "/api/send" {
			var req cftempmail.SendRequest
			key := r.Header.Get("Idempotency-Key")
			if r.Header.Get("Authorization") != "Bearer send-fixture" || key == "" || json.NewDecoder(r.Body).Decode(&req) != nil {
				t.Error("invalid fixture send request or credential")
				w.WriteHeader(403)
				return
			}
			// An eventual receipt can be interrupted, but this durable mark
			// must already be visible to another DB connection during POST.
			var attempted bool
			if err := e.pool.QueryRow(r.Context(), `SELECT cf_send_attempted FROM support_messages WHERE id=$1`, strings.TrimPrefix(key, "outflare-support:")).Scan(&attempted); err != nil || !attempted {
				t.Error("Worker request began before its attempt was durably recorded")
			}
			if existing, ok := seen[key]; ok && !reflect.DeepEqual(existing, req) {
				t.Error("same operation key changed payload")
			}
			seen[key] = req
			sent = append(sent, posted{key, req})
			switch req.Text {
			case "unknown":
				w.WriteHeader(502)
				fmt.Fprint(w, `{"id":"worker-u","status":"unknown","providerId":null,"messageId":null,"error":"private-upstream-text"}`)
			case "reject":
				w.WriteHeader(502)
				fmt.Fprint(w, `{"id":"worker-f","status":"failed","providerId":null,"messageId":null,"error":"private-upstream-text"}`)
			case "no-rfc":
				w.WriteHeader(202)
				fmt.Fprint(w, `{"id":"worker-without-rfc","status":"accepted","providerId":"opaque@example.org","messageId":null}`)
			default:
				w.WriteHeader(202)
				json.NewEncoder(w).Encode(map[string]string{"id": "worker-opaque", "status": "accepted", "messageId": "<" + req.Text + "@provider.test>", "providerId": "not-an-rfc"})
			}
			return
		}
		if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer read-fixture" {
			t.Error("unexpected Worker method or read credential")
			w.WriteHeader(403)
			return
		}
		switch r.URL.Path {
		case "/api/mail/config":
			fmt.Fprint(w, `{"senders":["*@desk.test"]}`)
		case "/api/emails":
			rows := []map[string]any{}
			size := 20
			if r.URL.Query().Get("pageSize") == "1" {
				size = 1
			} else {
				for _, row := range incoming {
					if row["toAddress"] == r.URL.Query().Get("to_address") {
						rows = append(rows, row)
					}
				}
			}
			json.NewEncoder(w).Encode(map[string]any{"page": 1, "total": len(rows), "totalPages": (len(rows) + size - 1) / size, "pageSize": size, "hasMore": false, "nextCursor": nil, "items": rows})
		default:
			for _, row := range incoming {
				if r.URL.Path == "/api/emails/"+row["id"].(string) {
					json.NewEncoder(w).Encode(row)
					return
				}
			}
			w.WriteHeader(404)
		}
	}))
	t.Cleanup(worker.Close)
	e.integrations.Client.BaseURLs[cftempmail.ID] = worker.URL
	integration := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": cftempmail.ID, "brand_id": brand,
		"credentials": map[string]string{"origin": "https://fixture.example", "api_key": "read-fixture", "send_key": "send-fixture"}})["id"].(string)
	bind := func(address string) string {
		t.Helper()
		return owner.must(201, "POST", base+"/cf-temp-mail/"+integration+"/mailboxes", map[string]string{"brand_id": brand, "recipient": address, "purpose": "support"})["mailbox_id"].(string)
	}
	older, box := bind(readonlyAddr), bind(boxAddr)
	enable := func(on bool) {
		t.Helper()
		owner.must(200, "PUT", base+"/mailboxes/"+box+"/cf-outbound", map[string]bool{"enabled": on})
	}
	syncNew := func(mailbox string) {
		t.Helper()
		if n, err := e.sync.Sync(ctx, ws, mailbox); err != nil || n != 1 {
			t.Fatalf("sync imported %d: %v", n, err)
		}
	}
	convFor := func(id string) string {
		t.Helper()
		return brandOf(t, e, `SELECT conversation_id::text FROM support_messages WHERE message_id=$1`, id)
	}
	reply := func(conv, body string) string {
		t.Helper()
		return owner.must(201, "POST", brandAPI+"/conversations/"+conv+"/replies", map[string]string{"body": body})["id"].(string)
	}
	status := func(id, want string) {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for {
			if got := brandOf(t, e, `SELECT status FROM support_messages WHERE id=$1`, id); got == want {
				return
			} else if time.Now().After(deadline) {
				t.Fatalf("message status %s, want %s", got, want)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := e.pool.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}

	// Simulate a worker stopping after the remote outcome but before its
	// local receipt commit. Keep the independently committed attempt mark.
	// Wait for the previous job's bookkeeping to avoid racing its completion.
	rewind := func(id string) {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for {
			if got := brandOf(t, e, `SELECT status FROM jobs WHERE kind='support.send' AND payload->>'message_id'=$1`, id); got == "succeeded" {
				break
			} else if time.Now().After(deadline) {
				t.Fatalf("job status %s, want succeeded", got)
			}
			time.Sleep(20 * time.Millisecond)
		}
		exec(`UPDATE support_messages SET status='sending', sent_at=NULL,message_id='',error=NULL WHERE id=$1`, id)
		exec(`UPDATE jobs SET status='queued',run_at=now() WHERE kind='support.send' AND payload->>'message_id'=$1`, id)
	}

	// Before explicit opt-in, even the widget cannot offer offline email.
	widget := owner.must(201, "POST", brandAPI+"/chat-widgets", map[string]any{"allowed_origins": []string{"website.example"}})
	chat := "/chat/" + widget["key"].(string)
	_, session := chatCall(t, e.h, "POST", chat+"/session", "", map[string]any{})
	token := session["token"].(string)
	if code, r := chatCall(t, e.h, "POST", chat+"/messages", token, map[string]any{"body": "widget question", "email": "visitor@customer.test"}); code != 201 {
		t.Fatalf("chat %d: %v", code, r)
	}
	chatID := brandOf(t, e, `SELECT id::text FROM support_conversations WHERE brand_id=$1 AND channel='chat'`, brand)
	exec(`UPDATE support_conversations SET first_message_at=now()-interval '10 min' WHERE id=$1`, chatID)
	if _, r := chatCall(t, e.h, "GET", chat+"/messages", token, nil); r["waiting"] != nil {
		t.Fatalf("receive-only promised email: %v", r)
	}
	enable(true)
	if _, r := chatCall(t, e.h, "GET", chat+"/messages", token, nil); r["waiting"] != "email" {
		t.Fatalf("enabled sender not offered: %v", r)
	}

	assertDraftOnly := func(conv string) {
		t.Helper()
		err := pgx.BeginFunc(ctx, e.pool, func(tx pgx.Tx) error {
			_, err := support.QueueReply(ctx, tx, support.Reply{WorkspaceID: ws, ConversationID: conv, Body: "undelivered draft", Automatic: true})
			return err
		})
		var blocked support.ErrBlocked
		if !errors.As(err, &blocked) {
			t.Fatalf("unattended CF send wasn't refused: %v", err)
		}
	}

	longSubject := strings.Repeat("📩", 125) + " original"
	add(boxAddr, from, person, longSubject, "<original@customer.test>", "")
	syncNew(box)
	conv := convFor("original@customer.test")
	assertDraftOnly(conv)
	if got := brandOf(t, e, `SELECT contact_email FROM support_conversations WHERE id=$1`, conv); got != person {
		t.Fatalf("lost Reply-To: %s", got)
	}
	if got := brandOf(t, e, `SELECT from_email FROM support_messages WHERE conversation_id=$1`, conv); got != from {
		t.Fatalf("lost original author: %s", got)
	}
	exec(`UPDATE mailboxes SET display_name=$2 WHERE id=$1`, box, strings.Repeat("名", 115)+"\r\n"+strings.Repeat("📩", 12))
	// A hold on this same address in a different brand must not block this
	// brand's Support, at queue time or when the job dispatches.
	otherBrand := owner.must(201, "POST", base+"/brands", map[string]string{"name": "Other", "handle": "separate"})["id"].(string)
	exec(`INSERT INTO suppressions (workspace_id,brand_id,kind,value,reason) VALUES ($1,$2,'email',$3,'manual')`, ws, otherBrand, person)
	revoked := reply(conv, "revoked")
	enable(false)
	e.runJobs(t)
	status(revoked, "failed")
	if count() != 0 {
		t.Fatal("revoked pending job contacted Worker")
	}
	enable(true)

	mid := reply(conv, "one")
	status(mid, "sent")
	p := last()
	if p.key != "outflare-support:"+mid || p.msg.From != boxAddr || !reflect.DeepEqual(p.msg.To, []string{person}) || p.msg.InReplyTo != "<original@customer.test>" ||
		!reflect.DeepEqual(p.msg.References, []string{"<original@customer.test>"}) || !strings.HasPrefix(p.msg.Subject, "Re: ") ||
		len(utf16.Encode([]rune(p.msg.Subject))) > 255 || len(utf16.Encode([]rune(p.msg.FromName))) > 128 || strings.ContainsAny(p.msg.FromName, "\r\n") {
		t.Fatalf("wrong Worker envelope/thread/headers: %+v", p)
	}
	if got := brandOf(t, e, `SELECT message_id FROM support_messages WHERE id=$1`, mid); got != "one@provider.test" {
		t.Fatalf("wrong RFC: %s", got)
	}

	// A process can stop after the provider accepts but before the bookkeeping
	// commit. Simulate replay of the persisted job, not a second send action.
	rewind(mid)
	status(mid, "sent")
	if count() != 2 || !reflect.DeepEqual(last(), p) {
		t.Fatal("queue replay changed its key, sender, body or thread")
	}

	add(boxAddr, person, person, "Changed subject", "<joined@customer.test>", "<one@provider.test>")
	syncNew(box)
	if convFor("joined@customer.test") != conv {
		t.Fatal("real provider RFC reply not joined")
	}
	// Neither a copied reference, nor additionally copying someone's Reply-To,
	// lets a different author append mail to their conversation.
	add(boxAddr, "other@customer.test", person, longSubject, "<forged@customer.test>", "<one@provider.test>")
	syncNew(box)
	if convFor("forged@customer.test") == conv {
		t.Fatal("unrelated author joined original")
	}
	add(readonlyAddr, person, person, longSubject, "<otherbox@customer.test>", "<one@provider.test>")
	syncNew(older)
	if convFor("otherbox@customer.test") == conv {
		t.Fatal("wrong mailbox joined original")
	}
	empty := reply(conv, "no-rfc")
	status(empty, "sent")
	if got := brandOf(t, e, `SELECT message_id FROM support_messages WHERE id=$1`, empty); got != "" {
		t.Fatalf("fabricated RFC: %s", got)
	}
	add(boxAddr, person, person, longSubject, "<no-parent@customer.test>", "")
	syncNew(box)
	if convFor("no-parent@customer.test") == conv {
		t.Fatal("subject alone incorrectly joined missing-RFC provider mail")
	}
	for _, tc := range []struct{ body, outcome string }{{"unknown", "unknown"}, {"reject", "failed"}} {
		before := count()
		id := reply(conv, tc.body)
		status(id, tc.outcome)
		if count() != before+1 {
			t.Fatal("unexpected retry of terminal provider status")
		}
		if got := brandOf(t, e, `SELECT error FROM support_messages WHERE id=$1`, id); strings.Contains(got, "private-upstream-text") {
			t.Fatal("leaked raw provider error")
		}
		if tc.outcome == "failed" {
			// A real terminal failure receipt of that very same key IS
			// proof of failure, even if it had to be obtained again.
			failedSubmission := last()
			rewind(id)
			status(id, "failed")
			if count() != before+2 || !reflect.DeepEqual(last(), failedSubmission) {
				t.Fatal("definitive failed receipt recovery changed request")
			}
		}
	}
	// If a previously accepted submission cannot safely be rechecked once
	// the grant is revoked, neither a replacement grant nor a newly blocked
	// recipient establishes that the first attempt failed. Do not POST.
	revokeRecovery := reply(conv, "accepted-before-revocation")
	status(revokeRecovery, "sent")
	beforeRevoke := count()
	enable(false)
	rewind(revokeRecovery)
	status(revokeRecovery, "unknown")
	if count() != beforeRevoke {
		t.Fatal("recovery contacted a revoked Worker")
	}
	enable(true)

	// Even when the same origin/credential is reauthorized, the caller
	// approved a different grant. Never dispatch an old job under it.
	regrantRecovery := reply(conv, "accepted-before-regrant")
	status(regrantRecovery, "sent")
	beforeRegrant := count()
	enable(false)
	enable(true)
	rewind(regrantRecovery)
	status(regrantRecovery, "unknown")
	if count() != beforeRegrant {
		t.Fatal("old operation replayed under a replacement grant")
	}

	holdRecovery := reply(conv, "accepted-before-hold")
	status(holdRecovery, "sent")
	beforeHold := count()
	// The same hold moved onto this brand *does* apply.
	exec(`UPDATE suppressions SET brand_id=$2 WHERE workspace_id=$1 AND value=$3`, ws, brand, person)
	rewind(holdRecovery)
	status(holdRecovery, "unknown")
	if count() != beforeHold {
		t.Fatal("recovery ignored a newly blocked recipient")
	}
	owner.must(409, "POST", brandAPI+"/conversations/"+conv+"/replies", map[string]string{"body": "not-allowed"})

	// Open-page replies remain chat only. A closed tab selects the capable
	// mailbox (NOT the older receive-only one). A private email response may
	// return to the same chat only when the site verified its exact contact.
	before := count()
	here := reply(chatID, "chat-online")
	status(here, "sent")
	if count() != before {
		t.Fatal("emailed a visitor still in chat")
	}
	exec(`UPDATE support_conversations SET visitor_seen_at=now()-interval '10 min' WHERE id=$1`, chatID)
	assertDraftOnly(chatID)
	gone := reply(chatID, "chat-offline")
	status(gone, "sent")
	if r := last(); count() != before+1 || r.msg.From != boxAddr || !reflect.DeepEqual(r.msg.To, []string{"visitor@customer.test"}) {
		t.Fatalf("wrong offline sender/recipient: %+v", r)
	}
	add(boxAddr, "visitor@customer.test", "", "Changed chat subject", "<visitor@customer.test>", "<chat-offline@provider.test>")
	syncNew(box)
	if private := convFor("visitor@customer.test"); private == chatID || brandOf(t, e, `SELECT channel FROM support_conversations WHERE id=$1`, private) != "email" {
		t.Fatal("an unverified chat must not display private email")
	}
	totalBefore := brandOf(t, e, `SELECT count(*)::text FROM support_messages WHERE conversation_id=$1`, chatID)

	// The site's proof for a contact must be for the actual email on this
	// conversation. A historical boolean alone (with no exact address), or
	// signing in as another contact, must not make inbound email visible.
	exec(`UPDATE support_conversations SET identity_verified=true WHERE id=$1`, chatID)
	secret := owner.must(200, "POST", brandAPI+"/chat-widgets/"+widget["id"].(string)+"/identity-secret", nil)["secret"].(string)
	verify := func(email string) {
		t.Helper()
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write([]byte(email))
		code, v := chatCall(t, e.h, "POST", chat+"/session", token, map[string]any{"identity": map[string]string{"email": email, "signature": hex.EncodeToString(mac.Sum(nil))}})
		if code != 200 || v["verified"] != true {
			t.Fatalf("site fixture verification: %d %+v", code, v)
		}
	}
	verify("another@customer.test")
	if got := brandOf(t, e, `SELECT COALESCE(verified_contact_email,'') FROM support_conversations WHERE id=$1`, chatID); got != "" {
		t.Fatal("verified the wrong chat contact")
	}
	if got := brandOf(t, e, `SELECT count(*)::text FROM support_messages WHERE conversation_id=$1`, chatID); got != totalBefore {
		t.Fatal("private message leaked to chat")
	}
	verify("visitor@customer.test")
	if got := brandOf(t, e, `SELECT verified_contact_email FROM support_conversations WHERE id=$1`, chatID); got != "visitor@customer.test" {
		t.Fatal("missing proof of the chat's exact email")
	}
	add(boxAddr, "visitor@customer.test", "", "Another change", "<verified@customer.test>", "<chat-offline@provider.test>")
	syncNew(box)
	if convFor("verified@customer.test") != chatID {
		t.Fatal("verified reply did not return to originating chat")
	}

	// An older Worker may have discarded Reply-To (not the same thing as
	// proving that the sender used no Reply-To). The same default applies to
	// an email conversation imported before Outflare supported sending.
	const historical = "forms@gateway.test"
	add(boxAddr, historical, "", "Historical form", "", "")
	syncNew(box)
	old := brandOf(t, e, `SELECT id::text FROM support_conversations WHERE brand_id=$1 AND subject='Historical form'`, brand)
	oldURL := brandAPI + "/conversations/" + old
	view := owner.must(200, "GET", oldURL, nil)["conversation"].(map[string]any)
	if view["confirm_reply_to"] != true {
		t.Fatalf("legacy From was treated as a known destination: %v", view)
	}
	oldReply := oldURL + "/replies"
	beforeLegacy := count()
	owner.must(409, "POST", oldReply, map[string]string{"body": "unconfirmed"})
	owner.must(409, "POST", oldReply, map[string]string{"body": "different address", "confirmed_to": "someone@customer.test"})
	agent, aid := gatedAgent(t, owner, base, "Legacy support agent", "inbox.manage")
	owner.must(201, "POST", base+"/action-grants", map[string]any{"token_id": aid, "path": "**", "mode": "run"})
	held := agent.must(202, "POST", oldReply, map[string]string{"body": "held", "confirmed_to": historical})
	if held["approval_required"] != true || count() != beforeLegacy {
		t.Fatal("legacy confirmation was allowed to choose a recipient on its own")
	}
	ack := owner.must(201, "POST", oldReply, map[string]string{"body": "approved legacy reply", "confirmed_to": historical})["id"].(string)
	status(ack, "sent")
	if got := last().msg.To; !reflect.DeepEqual(got, []string{historical}) {
		t.Fatalf("confirmed reply went to %v", got)
	}
	// A normal Worker fallback supplies a non-null resolved replyTo even
	// for ordinary mail without an RFC Reply-To. No manual step is needed.
	add(boxAddr, historical, historical, "Fresh mail", "<fresh@gateway.test>", "")
	syncNew(box)
	fresh := convFor("fresh@gateway.test")
	freshView := owner.must(200, "GET", brandAPI+"/conversations/"+fresh, nil)["conversation"].(map[string]any)
	if freshView["confirm_reply_to"] == true {
		t.Fatal("Worker-resolved address unexpectedly needed an override")
	}
	status(reply(fresh, "known reply destination"), "sent")

}
