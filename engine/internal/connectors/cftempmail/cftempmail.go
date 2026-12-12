// Package cftempmail reads one workspace's own CF Temp Mail Worker on demand.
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
		Summary:     "Receive mail for selected addresses in the regular Inbox or Support.",
		Description: "After connecting, bind each exact To address to one brand served by this Worker. Its normal Inbox readers and authorized agents can read and triage imported messages. No outbound mail or changes to Worker messages.",
		Fields:      []c.Field{{Name: "origin", Label: "Worker HTTPS origin", Placeholder: "https://mail.example.com"}, {Name: "api_key", Label: "Worker API secret", Secret: true, Help: "The API_SECRET for your Worker. Outflare only makes GET requests."}}, Capabilities: []string{CapRead}}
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
	Page       int       `json:"page"`
	PageSize   int       `json:"pageSize"`
	TotalPages int       `json:"totalPages"`
	Items      []Summary `json:"items"`
}
type Detail struct {
	Summary
	Text *string `json:"textBody"`
}

var ErrMissing = errors.New("message not found")
var publicClient = netguard.Client(15 * time.Second)

const maxResponse = 4 << 20

func workerOrigin(raw string) (string, error) {
	u, e := url.Parse(strings.TrimSpace(raw))
	if e != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || (u.Port() != "" && u.Port() != "443") || (u.EscapedPath() != "" && u.EscapedPath() != "/") || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", c.Errf(c.ErrInvalid, "Enter the public HTTPS origin of your Worker, without a path, query, or credentials.")
	}
	return "https://" + u.Host, nil
}

func get(ctx context.Context, cl *c.Client, creds c.Creds, path string, out any) error {
	origin, e := workerOrigin(creds["origin"])
	if e != nil {
		return e
	}
	if creds["api_key"] == "" {
		return c.Errf(c.ErrInvalid, "The Worker API secret is required.")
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
	req, e := http.NewRequestWithContext(ctx, http.MethodGet, origin+path, nil)
	if e != nil {
		return c.Errf(c.ErrInvalid, "Invalid Worker address.")
	}
	req.Header.Set("Authorization", "Bearer "+creds["api_key"])
	req.Header.Set("Accept", "application/json")
	res, e := h.Do(req)
	if e != nil {
		return c.Errf(c.ErrUnavailable, "Could not reach the Worker.")
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case 401, 403:
		return c.Errf(c.ErrAuth, "The Worker refused the API secret.")
	case 404:
		return ErrMissing
	case 429:
		return c.Errf(c.ErrQuota, "The Worker rate limit was reached.")
	case 200:
	default:
		return c.Errf(c.ErrUnavailable, "The Worker returned HTTP %d.", res.StatusCode)
	}
	b, e := io.ReadAll(io.LimitReader(res.Body, maxResponse+1))
	if e != nil || len(b) > maxResponse || json.Unmarshal(b, out) != nil {
		return c.Errf(c.ErrUnavailable, "The Worker returned an unreadable or oversized response.")
	}
	return nil
}

func (Connector) List(ctx context.Context, cl *c.Client, creds c.Creds, recipient string, page, size int) (Page, error) {
	if recipient == "" {
		return Page{}, c.Errf(c.ErrInvalid, "A CF Temp Mail recipient is required.")
	}
	return list(ctx, cl, creds, recipient, page, size)
}

func list(ctx context.Context, cl *c.Client, creds c.Creds, recipient string, page, size int) (Page, error) {
	var p Page
	q := url.Values{"page": {strconv.Itoa(page)}, "pageSize": {strconv.Itoa(size)}}
	if recipient != "" {
		q.Set("to_address", recipient)
	}
	e := get(ctx, cl, creds, "/api/emails?"+q.Encode(), &p)
	if errors.Is(e, ErrMissing) {
		e = c.Errf(c.ErrInvalid, "The Worker inbox endpoint was not found.")
	}
	if e == nil && (p.Page != page || p.PageSize != size || p.Items == nil || p.TotalPages < 0 || len(p.Items) > size) {
		e = c.Errf(c.ErrUnavailable, "Unexpected Worker inbox format.")
	}
	return p, e
}
func (Connector) Test(ctx context.Context, cl *c.Client, creds c.Creds) (c.Account, error) {
	// The credential probe runs before a mailbox has been bound.
	_, e := list(ctx, cl, creds, "", 1, 1)
	return c.Account{}, e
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
	return d.Detail, e
}
