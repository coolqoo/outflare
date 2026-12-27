// Package cftempmail connects to one workspace's own CF Temp Mail Worker.
package cftempmail

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"

	"golang.org/x/net/html"

	c "github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/netguard"
)

const ID = "cf_temp_mail"
const CapRead = "cf_temp_mail.read"
const repo = "https://github.com/coolqoo/cf_temp_mail"

type Connector struct{}

func (Connector) Definition() c.Definition {
	return c.Definition{ID: ID, Name: "CF Temp Mail", Category: c.CategoryMailbox, BrandKind: c.KindShared, Auth: c.AuthAPIKey, Website: repo, DocsURL: repo + "#api-reference",
		Summary:     "Receive mail for selected addresses and optionally send from approved Support mailboxes.",
		Description: "Bind an exact address to one brand served by this Worker. Existing bindings are receive-only. Support sending needs a separate explicit opt-in for each address and an allowed sender route on the Worker. Not for cold email.",
		Fields:      []c.Field{{Name: "origin", Label: "Worker HTTPS origin", Placeholder: "https://mail.example.com"}, {Name: "api_key", Label: "Worker API secret", Secret: true, Help: "The API_SECRET for reading mail and inspecting sender routes."}, {Name: "send_key", Label: "Worker send secret", Secret: true, Optional: true, Help: "Optional. Enter SEND_SECRET to allow Support sending for selected addresses. If your Worker has no separate SEND_SECRET, explicitly enter API_SECRET here too. Leave empty for receive-only."}}, Capabilities: []string{CapRead}}
}

// The list and detail allowlists intentionally do not expose the Worker's
// separate verification-code/link fields, HTML, or arbitrary new metadata.
type Summary struct {
	ID         string    `json:"id"`
	To         string    `json:"toAddress"`
	Sender     string    `json:"sender"`
	Subject    string    `json:"subject"`
	ReceivedAt time.Time `json:"receivedAt"`
	IsRead     bool      `json:"isRead"`
}
type Page struct {
	Items      []Summary `json:"items"`
	HasMore    bool      `json:"hasMore"`
	NextCursor string    `json:"nextCursor"`
	ServerTime time.Time `json:"-"` // The HTTP Date header; zero when absent or invalid.
}
type Detail struct {
	Summary
	Text       *string  `json:"textBody"`
	MessageID  string   `json:"messageId"`
	InReplyTo  string   `json:"inReplyTo"`
	References []string `json:"references"`
	ReplyTo    string   `json:"replyTo"`
}

var ErrMissing = errors.New("message not found")

// ErrIncompatibleList means the Worker returned the old offset-only response
// contract, which cannot safely continue an incremental keyset scan.
var ErrIncompatibleList = c.Errf(c.ErrInvalid, "This Worker needs the current CF Temp Mail receiving API; upgrade it and try again.")
var publicClient = netguard.Client(15 * time.Second)

const maxResponse = 4 << 20

func workerOrigin(raw string) (string, error) {
	u, e := url.Parse(strings.TrimSpace(raw))
	if e != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || (u.Port() != "" && u.Port() != "443") || (u.EscapedPath() != "" && u.EscapedPath() != "/") || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", c.Errf(c.ErrInvalid, "Enter the public HTTPS origin of your Worker, without a path, query, or credentials.")
	}
	return "https://" + u.Host, nil
}

func request(ctx context.Context, cl *c.Client, creds c.Creds, method, path, secret string, body io.Reader) (*http.Client, *http.Request, error) {
	origin, e := workerOrigin(creds["origin"])
	if e != nil {
		return nil, nil, e
	}
	if creds[secret] == "" {
		return nil, nil, c.Errf(c.ErrInvalid, "The required Worker credential is missing.")
	}
	h := *publicClient
	// A connector-client endpoint override is installed by the test harness,
	// never supplied by an integration or its config.
	if cl != nil && cl.BaseURLs[ID] != "" {
		origin = cl.Base(ID, origin)
		if cl.HTTP != nil {
			h = *cl.HTTP
		} else {
			h = http.Client{Timeout: 15 * time.Second}
		}
	}
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	req, e := http.NewRequestWithContext(ctx, method, origin+path, body)
	if e != nil {
		return nil, nil, c.Errf(c.ErrInvalid, "Invalid Worker address.")
	}
	req.Header.Set("Authorization", "Bearer "+creds[secret])
	req.Header.Set("Accept", "application/json")
	return &h, req, nil
}

func get(ctx context.Context, cl *c.Client, creds c.Creds, path string, out any) error {
	_, err := getWithServerTime(ctx, cl, creds, path, out)
	return err
}

func getWithServerTime(ctx context.Context, cl *c.Client, creds c.Creds, path string, out any) (time.Time, error) {
	h, req, e := request(ctx, cl, creds, http.MethodGet, path, "api_key", nil)
	if e != nil {
		return time.Time{}, e
	}
	res, e := h.Do(req)
	if e != nil {
		return time.Time{}, c.Errf(c.ErrUnavailable, "Could not reach the Worker.")
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case 401, 403:
		return time.Time{}, c.Errf(c.ErrAuth, "The Worker refused the API secret.")
	case 404:
		return time.Time{}, ErrMissing
	case 429:
		return time.Time{}, c.Errf(c.ErrQuota, "The Worker rate limit was reached.")
	case 200:
	default:
		return time.Time{}, c.Errf(c.ErrUnavailable, "The Worker returned HTTP %d.", res.StatusCode)
	}
	b, e := io.ReadAll(io.LimitReader(res.Body, maxResponse+1))
	if e != nil || len(b) > maxResponse || json.Unmarshal(b, out) != nil {
		return time.Time{}, c.Errf(c.ErrUnavailable, "The Worker returned an unreadable or oversized response.")
	}
	// Date is a coarse observation of the Worker's clock. Never substitute a
	// message's receivedAt or the client clock when this header is missing.
	var serverTime time.Time
	if dates := res.Header.Values("Date"); len(dates) == 1 {
		if t, err := http.ParseTime(dates[0]); err == nil {
			serverTime = t.UTC()
		}
	}
	return serverTime, nil
}

// validListRecipient accepts an exact bound To address without imposing the
// more restrictive outbound sender address rules.
func validListRecipient(recipient string) bool {
	local, domain, ok := strings.Cut(recipient, "@")
	return ok && len(recipient) <= 254 && local != "" && domain != "" &&
		!strings.ContainsAny(domain, "@") && !strings.ContainsAny(recipient, "<>*") &&
		strings.IndexFunc(recipient, func(r rune) bool { return r <= 0x1f || r == 0x7f || unicode.IsSpace(r) }) < 0
}

// Cursors are opaque URL-safe strings from the Worker (max 256 bytes).
// Do not decode them or infer a cursor from a message ID or timestamp.
func validCursor(cursor string) bool {
	if len(cursor) == 0 || len(cursor) > 256 {
		return false
	}
	for _, c := range cursor {
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

// ListIncremental reads one page of the Worker's new since/keyset API. Use
// the bound original To address, not the SMTP envelope: forwarding an
// external domain into CF Temp Mail can change the envelope recipient.
// Offset-only Workers are incompatible; never downgrade to page polling.
func (Connector) ListIncremental(ctx context.Context, cl *c.Client, creds c.Creds, recipient string, since *time.Time, cursor string, size int) (Page, error) {
	if !validListRecipient(recipient) || size < 1 || size > 100 {
		return Page{}, c.Errf(c.ErrInvalid, "Invalid Worker inbox recipient or page size.")
	}
	q := url.Values{"to_address": {recipient}, "pageSize": {strconv.Itoa(size)}, "includeTotal": {"0"}}
	if since != nil {
		t := since.UTC()
		if t.Year() < 0 || t.Year() > 9999 {
			return Page{}, c.Errf(c.ErrInvalid, "Invalid Worker inbox since timestamp.")
		}
		q.Set("since", t.Format("2006-01-02T15:04:05.000Z"))
	}
	if cursor != "" {
		if !validCursor(cursor) {
			return Page{}, c.Errf(c.ErrInvalid, "Invalid Worker inbox cursor.")
		}
		q.Set("cursor", cursor)
	}
	return incrementalPage(ctx, cl, creds, q, cursor, size)
}

func incrementalPage(ctx context.Context, cl *c.Client, creds c.Creds, q url.Values, cursor string, size int) (Page, error) {
	// RawMessage distinguishes absent fields (the legacy contract) from
	// explicit JSON nulls (the modern contract's terminal cursor and totals).
	var wire struct {
		Page       json.RawMessage `json:"page"`
		PageSize   int             `json:"pageSize"`
		Total      json.RawMessage `json:"total"`
		TotalPages json.RawMessage `json:"totalPages"`
		HasMore    json.RawMessage `json:"hasMore"`
		NextCursor json.RawMessage `json:"nextCursor"`
		Items      json.RawMessage `json:"items"`
	}
	serverTime, err := getWithServerTime(ctx, cl, creds, "/api/emails?"+q.Encode(), &wire)
	if errors.Is(err, ErrMissing) {
		err = c.Errf(c.ErrInvalid, "The Worker inbox endpoint was not found.")
	}
	if err != nil {
		return Page{}, err
	}
	bad := c.Errf(c.ErrUnavailable, "Unexpected Worker inbox format.")
	var page, total, totalPages *int
	// All three fields are part of both actual response contracts. They can
	// be null in keyset mode; they cannot be missing, strings or negatives.
	if json.Unmarshal(wire.Page, &page) != nil || json.Unmarshal(wire.Total, &total) != nil ||
		json.Unmarshal(wire.TotalPages, &totalPages) != nil || wire.PageSize != size ||
		(total == nil) != (totalPages == nil) {
		return Page{}, bad
	}
	if total != nil {
		if *total < 0 || *totalPages < 0 {
			return Page{}, bad
		}
		expectedPages := *total / size
		if *total%size != 0 {
			expectedPages++
		}
		if *totalPages != expectedPages {
			return Page{}, bad
		}
	}
	if len(wire.HasMore) == 0 && len(wire.NextCursor) == 0 {
		// An old API ignores since and cursor. Reject it before decoding the
		// items; offset page one cannot safely advance an incremental scan.
		if page == nil || *page != 1 || total == nil {
			return Page{}, bad
		}
		return Page{}, ErrIncompatibleList
	}
	if (cursor == "" && (page == nil || *page != 1)) || (cursor != "" && page != nil) {
		return Page{}, bad
	}
	var hasMore *bool
	var next *string
	if json.Unmarshal(wire.HasMore, &hasMore) != nil || hasMore == nil ||
		json.Unmarshal(wire.NextCursor, &next) != nil {
		return Page{}, bad
	}
	var items []Summary
	if json.Unmarshal(wire.Items, &items) != nil || items == nil || len(items) > size {
		return Page{}, bad
	}
	p := Page{Items: items, HasMore: *hasMore, ServerTime: serverTime}
	if *hasMore {
		if next == nil || !validCursor(*next) || *next == cursor || len(items) != size {
			return Page{}, bad
		}
		p.NextCursor = *next
	} else if next != nil {
		return Page{}, bad
	}
	return p, nil
}

func (Connector) Test(ctx context.Context, cl *c.Client, creds c.Creds) (c.Account, error) {
	// Confirm the required API contract before any mailbox has been bound.
	// One item is enough, and no mailbox-wide COUNT or message import.
	_, err := incrementalPage(ctx, cl, creds, url.Values{"pageSize": {"1"}, "includeTotal": {"0"}}, "", 1)
	return c.Account{}, err
}
func (Connector) Read(ctx context.Context, cl *c.Client, creds c.Creds, id string) (Detail, error) {
	var d struct {
		Detail
		HTML *string `json:"htmlBody"`
	}
	e := get(ctx, cl, creds, "/api/emails/"+url.PathEscape(id), &d)
	if e == nil && d.ID != id {
		e = c.Errf(c.ErrUnavailable, "Unexpected Worker message.")
	}
	if e == nil && (d.Text == nil || strings.TrimSpace(*d.Text) == "") && d.HTML != nil {
		// Only text nodes go to the browser, never URL attributes or active markup.
		z := html.NewTokenizer(strings.NewReader(*d.HTML))
		var words []string
		hidden := ""
		for {
			t := z.Next()
			if t == html.ErrorToken {
				break
			}
			switch t {
			case html.StartTagToken:
				name, _ := z.TagName()
				if hidden == "" && (string(name) == "head" || string(name) == "style" || string(name) == "script") {
					hidden = string(name)
				}
			case html.EndTagToken:
				name, _ := z.TagName()
				if string(name) == hidden {
					hidden = ""
				}
			case html.TextToken:
				if hidden == "" {
					if v := strings.TrimSpace(string(z.Text())); v != "" {
						words = append(words, v)
					}
				}
			}
		}
		text := strings.Join(words, " ")
		d.Text = &text
	}
	d.MessageID = checkedID(d.MessageID)
	d.InReplyTo = checkedID(d.InReplyTo)
	d.References = threadReferences(d.References, "")
	if !ValidAddress(d.ReplyTo) {
		d.ReplyTo = ""
	}
	return d.Detail, e
}
