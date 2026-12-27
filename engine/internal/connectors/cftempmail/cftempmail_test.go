package cftempmail

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"testing"
	"time"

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

const fixtureCursor = "MjAyNi0xMi0yN1QwMTowMDowMC4wMDBafDE"
const fixtureRecipient = "Support+inbox@example.com"
const fixtureSummary = `{"id":"22222222-2222-4222-8222-222222222222","address":"forwarder@cf-inbox.example.net","toAddress":"Support+inbox@example.com","receivedAt":"2026-12-27T01:00:00.000Z","sender":"Sender <customer@example.net>","subject":"Hello","isRead":false}`
const fixtureTerminal = `{"page":1,"pageSize":1,"total":0,"totalPages":0,"hasMore":false,"nextCursor":null,"items":[]}`

func workerFixture(t *testing.T, handler http.HandlerFunc) (Connector, *c.Client, c.Creds) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return Connector{}, &c.Client{BaseURLs: map[string]string{ID: server.URL}}, c.Creds{
		"origin": "https://mail.example.com", "api_key": "cf_test_read", "send_key": "cf_test_send",
	}
}

func TestIncrementalReader(t *testing.T) {
	observed := time.Date(2026, 12, 27, 1, 0, 10, 0, time.UTC)
	since := time.Date(2026, 12, 27, 8, 23, 45, 987654321, time.FixedZone("UTC+8", 8*60*60))
	calls := 0
	v, cl, creds := workerFixture(t, func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Date", observed.Format(http.TimeFormat))
		if r.Method != "GET" || r.URL.Path != "/api/emails" || r.Header.Get("Authorization") != "Bearer cf_test_read" {
			t.Errorf("unexpected Worker request")
		}
		expected := url.Values{
			"to_address": {fixtureRecipient}, "includeTotal": {"0"}, "pageSize": {"1"}, "since": {"2026-12-27T00:23:45.987Z"},
		}
		if calls == 2 {
			expected.Set("cursor", fixtureCursor)
		}
		if !reflect.DeepEqual(r.URL.Query(), expected) {
			t.Errorf("unexpected list query %v", r.URL.Query())
		}
		if calls == 1 {
			fmt.Fprintf(w, `{"page":1,"pageSize":1,"total":null,"totalPages":null,"hasMore":true,"nextCursor":%q,"items":[%s]}`, fixtureCursor, fixtureSummary)
		} else {
			fmt.Fprint(w, `{"page":null,"pageSize":1,"total":null,"totalPages":null,"hasMore":false,"nextCursor":null,"items":[]}`)
		}
	})
	ctx := context.Background()
	p, err := v.ListIncremental(ctx, cl, creds, fixtureRecipient, &since, "", 1)
	if err != nil || !p.HasMore || p.NextCursor != fixtureCursor || !p.ServerTime.Equal(observed) ||
		len(p.Items) != 1 ||
		p.Items[0].To != fixtureRecipient {
		t.Fatalf("unexpected modern first page: %+v, %v", p, err)
	}
	p, err = v.ListIncremental(ctx, cl, creds, fixtureRecipient, &since, p.NextCursor, 1)
	if err != nil || p.HasMore || p.NextCursor != "" || !p.ServerTime.Equal(observed) || len(p.Items) != 0 || calls != 2 {
		t.Fatalf("unexpected modern last page: %+v, %v", p, err)
	}
}

func TestConnectionRequiresIncrementalAPI(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		legacy     bool
	}{
		{"modern", fixtureTerminal, false},
		{"legacy", `{"page":1,"pageSize":1,"total":0,"totalPages":0,"items":[]}`, true},
		{"modern more", fmt.Sprintf(`{"page":1,"pageSize":1,"total":null,"totalPages":null,"hasMore":true,"nextCursor":%q,"items":[%s]}`, fixtureCursor, fixtureSummary), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, cl, creds := workerFixture(t, func(w http.ResponseWriter, r *http.Request) {
				q := url.Values{"includeTotal": {"0"}, "pageSize": {"1"}}
				if r.Method != "GET" || r.URL.Path != "/api/emails" || !reflect.DeepEqual(r.URL.Query(), q) {
					t.Errorf("credential check must use a one-item modern list without COUNT: %s", r.URL)
				}
				fmt.Fprint(w, tc.body)
			})
			_, err := v.Test(context.Background(), cl, creds)
			if tc.legacy && !errors.Is(err, ErrIncompatibleList) || !tc.legacy && err != nil {
				t.Fatalf("unexpected probe response: %v", err)
			}
		})
	}
}

func TestIncrementalDiscardLegacyItems(t *testing.T) {
	// An old Worker ignores since/cursor. Even if its body contains another
	// recipient or malformed content, none of the items may reach the caller.
	v, cl, creds := workerFixture(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, `{"page":1,"pageSize":1,"total":2,"totalPages":2,"items":[%s]}`,
			strings.ReplaceAll(fixtureSummary, fixtureRecipient, "private-other-brand@example.com"))
	})
	p, err := v.ListIncremental(context.Background(), cl, creds, fixtureRecipient, nil, fixtureCursor, 1)
	if !errors.Is(err, ErrIncompatibleList) || p.Items != nil || p.NextCursor != "" || !p.ServerTime.IsZero() {
		t.Fatalf("legacy response must be an empty incompatible API error: %+v %v", p, err)
	}
}

func TestIncrementalMalformedResponses(t *testing.T) {
	more := fmt.Sprintf(`{"page":1,"pageSize":1,"total":null,"totalPages":null,"hasMore":true,"nextCursor":%q,"items":[%s]}`, fixtureCursor, fixtureSummary)
	for _, tc := range []struct{ name, body, cursor string }{
		{"not a list", `{}`, ""},
		{"not JSON", "unreadable private body", ""},
		{"legacy missing total", `{"page":1,"pageSize":1,"totalPages":0,"items":[]}`, ""},
		{"legacy null total", `{"page":1,"pageSize":1,"total":null,"totalPages":null,"items":[]}`, ""},
		{"legacy unexpected page", `{"page":2,"pageSize":1,"total":2,"totalPages":2,"items":[]}`, ""},
		{"missing hasMore", strings.Replace(fixtureTerminal, `"hasMore":false,`, "", 1), ""},
		{"missing nextCursor", strings.Replace(fixtureTerminal, `"nextCursor":null,`, "", 1), ""},
		{"null hasMore", strings.Replace(fixtureTerminal, `"hasMore":false`, `"hasMore":null`, 1), ""},
		{"string hasMore", strings.Replace(fixtureTerminal, `"hasMore":false`, `"hasMore":"false"`, 1), ""},
		{"terminal with cursor", strings.Replace(fixtureTerminal, `"nextCursor":null`, `"nextCursor":"opaque"`, 1), ""},
		{"terminal with empty string", strings.Replace(fixtureTerminal, `"nextCursor":null`, `"nextCursor":""`, 1), ""},
		{"more with null cursor", strings.Replace(more, `"`+fixtureCursor+`"`, "null", 1), ""},
		{"more with null items", strings.Replace(more, "["+fixtureSummary+"]", "null", 1), ""},
		{"more without full page", strings.Replace(more, "["+fixtureSummary+"]", "[]", 1), ""},
		{"more with oversize cursor", strings.Replace(more, fixtureCursor, strings.Repeat("A", 257), 1), ""},
		{"more with unsafe cursor", strings.Replace(more, fixtureCursor, "a&cursor=else", 1), ""},
		{"more with repeated cursor", strings.Replace(more, `"page":1`, `"page":null`, 1), fixtureCursor},
		{"first page null", strings.Replace(more, `"page":1`, `"page":null`, 1), ""},
		{"cursor non-null page", fixtureTerminal, fixtureCursor},
		{"mismatched page size", strings.Replace(fixtureTerminal, `"pageSize":1`, `"pageSize":2`, 1), ""},
		{"missing items", strings.Replace(fixtureTerminal, `,"items":[]`, "", 1), ""},
		{"negative total pages", strings.Replace(fixtureTerminal, `"totalPages":0`, `"totalPages":-1`, 1), ""},
		{"inconsistent counts", strings.Replace(fixtureTerminal, `"totalPages":0`, `"totalPages":1`, 1), ""},
		{"partial null counts", strings.Replace(fixtureTerminal, `"totalPages":0`, `"totalPages":null`, 1), ""},
		{"too many items", strings.Replace(more, "["+fixtureSummary+"]", "["+fixtureSummary+","+fixtureSummary+"]", 1), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v, cl, creds := workerFixture(t, func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, tc.body) })
			p, err := v.ListIncremental(context.Background(), cl, creds, fixtureRecipient, nil, tc.cursor, 1)
			if err == nil || errors.Is(err, ErrIncompatibleList) || c.KindOf(err) != c.ErrUnavailable || p.Items != nil || p.NextCursor != "" {
				t.Fatalf("malformed response must not downgrade or pass through data: %+v %v", p, err)
			}
		})
	}
}

func TestIncrementalHTTPFailureIsNotLegacy(t *testing.T) {
	for _, tc := range []struct {
		code int
		kind string
	}{
		{401, c.ErrAuth}, {403, c.ErrAuth}, {404, c.ErrInvalid}, {429, c.ErrQuota}, {500, c.ErrUnavailable},
	} {
		t.Run(fmt.Sprint(tc.code), func(t *testing.T) {
			v, cl, creds := workerFixture(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.code)
				fmt.Fprint(w, "provider-private-error")
			})
			p, err := v.ListIncremental(context.Background(), cl, creds, fixtureRecipient, nil, "", 1)
			if err == nil || errors.Is(err, ErrIncompatibleList) || c.KindOf(err) != tc.kind || p.Items != nil || strings.Contains(err.Error(), "provider-private-error") {
				t.Fatalf("unexpected HTTP failure mapping: %+v %v", p, err)
			}
			_, err = v.Test(context.Background(), cl, creds)
			if err == nil || errors.Is(err, ErrIncompatibleList) || c.KindOf(err) != tc.kind {
				t.Fatalf("probe must preserve provider error: %v", err)
			}
		})
	}
}

func TestIncrementalServerTimeAndLocalValidation(t *testing.T) {
	for _, dates := range [][]string{nil, {"invalid"}, {"Fri, 25 Dec 2026 20:00:00 GMT", "Sat, 26 Dec 2026 20:00:00 GMT"}} {
		t.Run(fmt.Sprint(dates), func(t *testing.T) {
			calls := 0
			v, cl, creds := workerFixture(t, func(w http.ResponseWriter, r *http.Request) {
				calls++
				w.Header()["Date"] = dates
				if r.URL.Query().Has("since") || r.URL.Query().Has("cursor") || r.URL.Query().Has("page") {
					t.Error("empty times and cursors must be omitted")
				}
				fmt.Fprint(w, fixtureTerminal)
			})
			ctx := context.Background()
			p, err := v.ListIncremental(ctx, cl, creds, fixtureRecipient, nil, "", 1)
			if err != nil || !p.ServerTime.IsZero() {
				t.Fatalf("unusable Date must be zero, not a substituted time: %+v %v", p, err)
			}
			for _, tc := range []struct {
				recipient, cursor string
				size              int
			}{
				{"", "", 1}, {"*@" + "example.com", "", 1}, {"A <a@example.com>", "", 1},
				{fixtureRecipient, "cursor/unsafe", 1}, {fixtureRecipient, strings.Repeat("A", 257), 1},
				{fixtureRecipient, "", 0}, {fixtureRecipient, "", 101},
			} {
				if _, err := v.ListIncremental(ctx, cl, creds, tc.recipient, nil, tc.cursor, tc.size); err == nil || c.KindOf(err) != c.ErrInvalid {
					t.Fatalf("invalid inputs must fail locally: %v", err)
				}
			}
			if calls != 1 {
				t.Fatalf("local validation made a Worker request")
			}
		})
	}
}
