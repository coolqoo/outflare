package cftempmail

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	c "github.com/outflareai/outflare/engine/internal/connectors"
)

func workerMock(t *testing.T, handler http.HandlerFunc) (*c.Client, c.Creds) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return &c.Client{BaseURLs: map[string]string{ID: server.URL}}, c.Creds{"origin": "https://worker.example.org", "api_key": "read-test", "send_key": "send-test"}
}

func letter() SendRequest {
	return SendRequest{From: "support@example.com", FromName: "Example Support", To: []string{"person@example.net"}, Subject: "Re: Help", Text: "Hello!",
		InReplyTo: "<parent@example.net>", References: []string{"<root@example.net>"}}
}

func TestSendAndReplayContract(t *testing.T) {
	const key = "support-op-1"
	var first []byte
	calls := 0
	cl, creds := workerMock(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.URL.RequestURI() != "/api/send" || r.Method != http.MethodPost || r.Header.Get("Idempotency-Key") != key || r.Header.Get("Authorization") != "Bearer send-test" || r.Header.Get("Content-Type") != "application/json" {
			t.Error("unexpected outbound request")
		}
		raw, _ := io.ReadAll(r.Body)
		var sent SendRequest
		if err := json.Unmarshal(raw, &sent); err != nil {
			t.Error(err)
		}
		if sent.From != "support@example.com" || sent.To[0] != "person@example.net" || sent.FromName != "Example Support" || sent.InReplyTo != "<parent@example.net>" ||
			!reflect.DeepEqual(sent.References, []string{"<root@example.net>", "<parent@example.net>"}) || sent.ReplyToID != "" {
			t.Error("wrong envelope or thread headers")
		}
		if first == nil {
			first = raw
		} else if !bytes.Equal(raw, first) {
			t.Error("different wire payload on replay")
		}
		w.WriteHeader(202)
		fmt.Fprint(w, `{"id":"worker-1","status":"accepted","providerId":"provider-2","messageId":"<rfc-3@mail.example.com>"}`)
	})
	for range 2 {
		got, err := (Connector{}).Send(context.Background(), cl, creds, key, letter())
		if err != nil || got.ID != "worker-1" || got.ProviderID != "provider-2" || got.MessageID != "<rfc-3@mail.example.com>" || got.Status != "accepted" {
			t.Fatalf("unexpected receipt: %#v %v", got, err)
		}
	}
	if calls != 2 {
		t.Fatalf("%d calls", calls)
	}
}

func TestWorkerSendOutcomes(t *testing.T) {
	cases := []struct {
		name     string
		status   int
		body     string
		expected error
		kind     string
		wantID   bool
	}{
		{"accepted_no_rfc", 202, `{"id":"out","providerId":"<receipt@looks.like.a.header.test>","messageId":null,"status":"accepted"}`, nil, "", true},
		{"accepted_invalid_rfc", 202, `{"id":"out","providerId":"provider","messageId":"<x@d>\r\ny","status":"accepted"}`, nil, "", true},
		{"accepted_without_receipt", 202, `{"status":"accepted"}`, ErrSendUnknown, "", false},
		{"wrong_http_success", 200, `{"id":"out","status":"accepted"}`, ErrSendUnknown, "", false},
		{"in_flight", 409, `{"id":"out","status":"sending"}`, ErrSendPending, "", true},
		{"key_conflict", 409, `{"error":"private-upstream-error"}`, nil, c.ErrInvalid, false},
		{"failed", 502, `{"id":"out","status":"failed","error":"private-upstream-error"}`, nil, c.ErrUnavailable, true},
		{"unknown", 502, `{"id":"out","status":"unknown","error":"private-upstream-error"}`, ErrSendUnknown, "", true},
		{"missing_endpoint_or_source", 404, "private-upstream-error", nil, c.ErrInvalid, false},
		{"wrong_key", 401, "private-upstream-error", nil, c.ErrAuth, false},
		{"revoked_route", 403, "private-upstream-error", nil, c.ErrAuth, false},
		{"rate_limited", 429, "private-upstream-error", nil, c.ErrQuota, false},
		{"bad_envelope", 400, "private-upstream-error", nil, c.ErrInvalid, false},
		{"malformed_accepted", 202, "<html>private-upstream-error", ErrSendUnknown, "", false},
		{"large_response", 202, strings.Repeat("x", 16<<10+1), ErrSendUnknown, "", false},
		{"unrecognized_502", 502, "private-upstream-error", ErrSendUnknown, "", false},
		{"unexpected_status", 400 + 100, `{"id":"out","status":"accepted"}`, ErrSendUnknown, "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			cl, creds := workerMock(t, func(w http.ResponseWriter, r *http.Request) {
				calls++
				w.WriteHeader(tc.status)
				io.WriteString(w, tc.body)
			})
			got, err := (Connector{}).Send(context.Background(), cl, creds, "key", letter())
			if (got.ID != "") != tc.wantID || got.MessageID != "" {
				t.Errorf("wrong receipt: %#v", got)
			}
			if tc.expected != nil && !errors.Is(err, tc.expected) || tc.kind != "" && (err == nil || c.KindOf(err) != tc.kind) || tc.kind == "" && tc.expected == nil && err != nil {
				t.Errorf("unexpected outcome: %v", err)
			}
			if err != nil && (strings.Contains(err.Error(), "private-upstream-error") || strings.Contains(err.Error(), creds["send_key"])) {
				t.Error("leaked response or secret")
			}
			if calls != 1 {
				t.Errorf("made %d requests", calls)
			}
		})
	}
}

func TestSendNeverFallsBackOrRedirects(t *testing.T) {
	v := Connector{}
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("send credentials were redirected") }))
	t.Cleanup(target.Close)
	calls := 0
	cl, creds := workerMock(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	})
	readOnly := c.Creds{"origin": creds["origin"], "api_key": creds["api_key"]}
	if _, err := v.Send(context.Background(), cl, readOnly, "key", letter()); err == nil {
		t.Fatal("receive-only credentials allowed to send")
	}
	named := letter()
	named.ReplyToID = "worker-in-1"
	for _, tc := range []struct {
		key string
		msg SendRequest
	}{{"bad\nkey", letter()}, {"", letter()}, {"key", named}} {
		if _, err := v.Send(context.Background(), cl, creds, tc.key, tc.msg); err == nil {
			t.Fatal("invalid message submitted")
		}
	}
	huge := letter()
	huge.Text = strings.Repeat("a", 256<<10)
	if _, err := v.Send(context.Background(), cl, creds, "key", huge); err == nil {
		t.Fatal("oversize message submitted")
	}
	if calls != 0 {
		t.Fatal("read key or invalid message was sent")
	}
	if _, err := v.Send(context.Background(), cl, creds, "key", letter()); !errors.Is(err, ErrSendUnknown) {
		t.Fatal("unexpected redirect result", err)
	}
	if calls != 1 {
		t.Fatal("unexpected request count")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := v.Send(ctx, cl, creds, "key", letter()); !errors.Is(err, ErrSendUnknown) {
		t.Fatal("transport failure not treated conservatively", err)
	}
}

func TestReadOnlyRouteInspection(t *testing.T) {
	calls := 0
	cl, creds := workerMock(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "GET" || r.Header.Get("Authorization") != "Bearer read-test" || r.Header.Get("Idempotency-Key") != "" {
			t.Error("unexpected route verification credential or method")
		}
		switch r.URL.Path {
		case "/api/mail/config":
			fmt.Fprint(w, `{"senders":["Info@EXAMPLE.com","*@other.test"],"separateSecret":true}`)
		case "/api/emails":
			fmt.Fprint(w, `{"page":1,"pageSize":1,"total":0,"totalPages":0,"hasMore":false,"nextCursor":null,"items":[]}`)
		default:
			t.Error("unexpected send or settings endpoint")
		}
	})
	if _, err := (Connector{}).Test(context.Background(), cl, creds); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		address string
		want    bool
	}{{"iNfo@example.com", true}, {"alice+sales@other.test", true}, {"alice@sub.other.test", false}, {"sales@example.com", false}} {
		ok, err := (Connector{}).CanSend(context.Background(), cl, creds, tc.address)
		if err != nil || ok != tc.want {
			t.Errorf("%s: got %t %v", tc.address, ok, err)
		}
	}
	before := calls
	if ok, _ := (Connector{}).CanSend(context.Background(), cl, creds, "*@other.test"); ok {
		t.Error("accepted a wildcard binding")
	}
	delete(creds, "send_key")
	if ok, err := (Connector{}).CanSend(context.Background(), cl, creds, "info@example.com"); ok || err != nil || before != calls {
		t.Fatal("read-only binding was probed for sending")
	}
	found := false
	for _, field := range (Connector{}).Definition().Fields {
		if field.Name == "send_key" {
			found = field.Optional && field.Secret
		}
	}
	if !found {
		t.Fatal("send credential must be optional and secret")
	}
}

func TestReadThreadMetadataIsValidatedAndOptional(t *testing.T) {
	cl, creds := workerMock(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/emails/a":
			fmt.Fprint(w, `{"id":"a","replyTo":"reply@example.com","messageId":"<a@x>","inReplyTo":"bad-header","references":["<root@host>","not-a-message-id","<v@[IPv6:2001:db8::1]>","<root@host>"]}`)
		case "/api/emails/b":
			fmt.Fprint(w, `{"id":"b","textBody":"old Worker"}`)
		case "/api/emails/c":
			fmt.Fprint(w, `{"id":"c","replyTo":"x@example.com\r\nBcc: person@example.net","messageId":"provider-id"}`)
		}
	})
	a, err := (Connector{}).Read(context.Background(), cl, creds, "a")
	if err != nil || a.MessageID != "<a@x>" || a.ReplyTo != "reply@example.com" || a.InReplyTo != "" || !reflect.DeepEqual(a.References, []string{"<v@[IPv6:2001:db8::1]>", "<root@host>"}) {
		t.Fatalf("bad parsed ids: %#v %v", a, err)
	}
	for _, id := range []string{"b", "c"} {
		d, err := (Connector{}).Read(context.Background(), cl, creds, id)
		if err != nil || d.MessageID != "" || d.ReplyTo != "" || d.InReplyTo != "" || len(d.References) > 0 {
			t.Fatalf("bad optional headers: %#v %v", d, err)
		}
	}
	var refs []string
	for i := range 40 {
		refs = append(refs, fmt.Sprintf("<some.long.address.id.%d@a.somewhat.long.example.org>", i))
	}
	parent := refs[2]
	got := threadReferences(refs, parent)
	if len(got) > 32 || len(strings.Join(got, " ")) > 900 || got[len(got)-1] != parent || got[len(got)-2] != refs[39] {
		t.Fatalf("bad bounded chain: %q", got)
	}
}

func TestValidAddressFollowsWorkerBareMailboxGrammar(t *testing.T) {
	for _, address := range []string{"support+acme@example.com", "first.last@a.example.org", "a@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.example"} {
		if !ValidAddress(address) {
			t.Errorf("rejected valid mailbox: %q", address)
		}
	}
	for _, address := range []string{"*@example.com", "A <a@example.com>", "a..b@example.com", "u@localhost", "u@-host.example", "u@exämple.org", "a@b.example\nBcc:c@d.example", strings.Repeat("x", 65) + "@example.org", "u@" + strings.Repeat("x", 64) + ".net"} {
		if ValidAddress(address) {
			t.Errorf("accepted invalid mailbox: %q", address)
		}
	}
}
