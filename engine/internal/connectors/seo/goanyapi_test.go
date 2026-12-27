package seo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	c "github.com/outflareai/outflare/engine/internal/connectors"
)

const goAnyTestKey = "test_not_a_real_goanyapi_key"

var goAnyCreds = c.Creds{"api_key": goAnyTestKey}

func goAnyFake(t *testing.T, handle http.HandlerFunc) *c.Client {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("Authorization") != "Bearer "+goAnyTestKey || strings.Contains(r.RequestURI, goAnyTestKey) {
			t.Error("wrong method or credential transport")
			w.WriteHeader(401)
			return
		}
		handle(w, r)
	}))
	t.Cleanup(s.Close)
	return &c.Client{BaseURLs: map[string]string{"goanyapi": s.URL}}
}

func TestGoAnyAPIConnectionAndOverview(t *testing.T) {
	g := GoAnyAPI{}
	if d := g.Definition(); !d.Has(c.CapSERP) || !d.Has(c.CapSEO) || len(d.Capabilities) != 2 || len(d.Fields) != 1 || !d.Fields[0].Secret ||
		len(g.SEOReports()) != 1 || g.SEOReports()[0] != c.SEOOverview {
		t.Fatalf("definition %+v", d)
	}
	n := 0
	cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) {
		n++
		switch r.URL.Path {
		case "/api/v1/credits/balance":
			if r.URL.RawQuery != "" {
				t.Error("balance must have no query")
			}
			io.WriteString(w, `{"code":"ok","data":{"remainingCredits":0,"rateLimit":{"enabled":true,"scope":"user","requestsPerSecond":5,"windowSeconds":1}}}`)
		case "/api/v1/backlink":
			if r.URL.Query().Get("domain") != "example.com" || len(r.URL.Query()) != 1 {
				t.Error("wrong domain query")
			}
			io.WriteString(w, `{"code":"ok","data":{"endpoint":"backlink","domain":"example.com","costCredits":4,"remainingCredits":8,"domainRating":17.5,"backlinks":884,"refdomains":388,"topBacklinks":[{"urlFrom":"https://blog.example/link","urlTo":"https://example.com"}]}}`)
		default:
			t.Errorf("unexpected %s", r.URL.Path)
			w.WriteHeader(404)
		}
	})
	a, err := g.Test(ctx, cl, goAnyCreds)
	if err != nil || a.Credits == nil || *a.Credits != 0 || n != 1 {
		t.Fatalf("zero balance is a valid connection: %+v %v, calls %d", a, err, n)
	}
	for _, report := range []string{c.SEOKeywords, c.SEOBacklinks, c.SEOLinks, c.SEOPages, c.SEOCompetitors, c.SEOAudit, c.SEODonor} {
		if _, err := g.SEOReport(ctx, cl, goAnyCreds, q(report)); c.KindOf(err) != c.ErrInvalid {
			t.Fatalf("%s: %v", report, err)
		}
	}
	if n != 1 {
		t.Fatal("unsupported reports spent credits")
	}
	rep, err := g.SEOReport(ctx, cl, goAnyCreds, q(c.SEOOverview))
	if err != nil || n != 2 || val(rep.Totals.DomainRating) != 17.5 || val(rep.Totals.Backlinks) != 884 || val(rep.Totals.ReferringDomains) != 388 ||
		rep.Totals.OrganicTraffic != nil || rep.Totals.OrganicKeywords != nil || rep.Totals.Top3 != nil || len(rep.Rows) != 0 ||
		rep.Cost != (c.SEOCost{Units: 4}) {
		t.Fatalf("overview %+v %v", rep, err)
	}
	if e := g.Estimate(q(c.SEOOverview)); e != (c.SEOCost{Units: 4, Estimated: true}) {
		t.Fatalf("estimate %+v", e)
	}
}

func TestGoAnyAPIBillingAndErrors(t *testing.T) {
	for _, tt := range []struct {
		name   string
		status int
		body   string
		kind   string
		cost   c.SEOCost
	}{
		{"explicit free", 200, `{"code":"ok","data":{"endpoint":"backlink","domain":"example.com","backlinks":0,"costCredits":0}}`, "", c.SEOCost{}},
		{"price fallback", 200, `{"code":"ok","data":{"endpoint":"backlink","domain":"example.com","domainRating":0}}`, "", c.SEOCost{Units: 4, Estimated: true}},
		{"returned price", 200, `{"code":"ok","data":{"endpoint":"backlink","domain":"example.com","topBacklinks":[],"costCredits":3}}`, "", c.SEOCost{Units: 3}},
		{"wrong target", 200, `{"code":"ok","data":{"endpoint":"backlink","domain":"unrelated.example","costCredits":4}}`, c.ErrUnavailable, c.SEOCost{Units: 4}},
		{"malformed paid data", 200, `{"code":"ok","data":{"endpoint":"backlink","domain":"example.com","costCredits":4,"backlinks":"bad"}}`, c.ErrUnavailable, c.SEOCost{Units: 4}},
		{"not JSON", 200, `no json`, c.ErrUnavailable, c.SEOCost{}},
		{"logical error", 200, `{"code":"invalid_api_key","message":"sensitive body"}`, c.ErrAuth, c.SEOCost{}},
		{"invalid request", 400, goAnyTestKey, c.ErrInvalid, c.SEOCost{}},
		{"wrong key", 401, goAnyTestKey, c.ErrAuth, c.SEOCost{}},
		{"no credits", 402, goAnyTestKey, c.ErrQuota, c.SEOCost{}},
		{"account rate limit", 429, goAnyTestKey, c.ErrUnavailable, c.SEOCost{}},
		{"unavailable", 502, goAnyTestKey, c.ErrUnavailable, c.SEOCost{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Retry-After", "7")
				w.WriteHeader(tt.status)
				io.WriteString(w, tt.body)
			})
			rep, err := (GoAnyAPI{}).SEOReport(ctx, cl, goAnyCreds, q(c.SEOOverview))
			if rep.Cost != tt.cost || (tt.kind == "" && err != nil) || (tt.kind != "" && (err == nil || c.KindOf(err) != tt.kind || strings.Contains(err.Error(), goAnyTestKey))) {
				t.Fatalf("cost %+v err %v", rep.Cost, err)
			}
			if tt.status == 429 {
				retry, busy := c.IsBusy(err)
				if !busy || retry != 7*time.Second || !c.IsThrottled(err) {
					t.Fatalf("missing throttle/Retry-After: %v", err)
				}
			}
		})
	}
}

func TestGoAnyAPIOverviewWithoutSettlement(t *testing.T) {
	for _, tt := range []struct {
		name    string
		fields  string
		credits float64
		zeroDR  bool
		invalid bool
	}{
		{"empty is free", `"topBacklinks":[]`, 0, false, false},
		{"zero rating is data", `"domainRating":0,"topBacklinks":[]`, 4, true, false},
		{"only selected records", `"topBacklinks":[{"urlFrom":"https://news.example/a","urlTo":"https://example.com/"}]`, 4, false, false},
		{"missing data is not zero", `"remainingCredits":97`, 0, false, true},
		{"invalid selected records", `"topBacklinks":[{}]`, 0, false, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintf(w, `{"code":"ok","data":{"endpoint":"backlink","domain":"example.com",%s}}`, tt.fields)
			})
			rep, err := (GoAnyAPI{}).SEOReport(ctx, cl, goAnyCreds, q(c.SEOOverview))
			if (err != nil) != tt.invalid || rep.Cost != (c.SEOCost{Units: tt.credits, Estimated: true}) ||
				rep.Totals.Backlinks != nil || rep.Totals.ReferringDomains != nil || (rep.Totals.DomainRating != nil) != tt.zeroDR ||
				(tt.zeroDR && *rep.Totals.DomainRating != 0) {
				t.Fatalf("report %+v, error %v", rep, err)
			}
		})
	}
}

func goAnyRows(start, n int) []map[string]any {
	rows := make([]map[string]any, 0, n+1)
	for i := 1; i <= n; i++ {
		rows = append(rows, map[string]any{"type": "organic", "rank": start + i, "title": " Article ", "position": map[string]int{"absolute": start + i + 2}, "url": fmt.Sprintf("https://www.example.com/%d", start+i)})
	}
	return rows
}

func goAnyResult(r *http.Request, start int, rows []map[string]any, next any, credit any) map[string]any {
	v := r.URL.Query()
	result := map[string]any{"search_parameters": map[string]any{"gl": v.Get("gl"), "hl": v.Get("hl"), "device": v.Get("device"), "start": start}, "results": rows}
	if next != nil {
		result["has_next_page"] = next
	}
	data := map[string]any{"endpoint": "serp-stable", "result": result}
	if credit != nil {
		data["costCredits"] = credit
	}
	return map[string]any{"code": "ok", "data": data}
}

func TestGoAnyAPIStableSERP(t *testing.T) {
	for _, relative := range []bool{false, true} {
		t.Run(fmt.Sprintf("page_local_%t", relative), func(t *testing.T) {
			var calls []int
			cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) {
				v := r.URL.Query()
				if r.URL.Path != "/api/v1/serp-stable" || v.Get("query") != "A & B" || v.Get("gl") != "de" || v.Get("hl") != "de" || v.Get("device") != "mobile" || v.Get("resolve_goto") != "true" || len(v) != 6 {
					t.Errorf("wrong Stable request: %s", r.URL.RequestURI())
				}
				start, _ := strconv.Atoi(v.Get("start"))
				calls = append(calls, start)
				rows := goAnyRows(start, 10)
				if relative {
					for i := range rows {
						rows[i]["rank"] = i + 1
					}
				}
				rows = append(rows, map[string]any{"type": "paid", "rank": 1, "url": "https://ads.example/ad"})
				json.NewEncoder(w).Encode(goAnyResult(r, start, rows, true, 1))
			})
			g := GoAnyAPI{}
			sq := c.SERPQuery{Keyword: "A & B", Country: "DE", Device: "mobile", Depth: 15}
			if e := g.EstimateSERP(sq); e != (c.SEOCost{Units: 2, Estimated: true}) {
				t.Fatalf("estimate %+v", e)
			}
			out, err := g.SERP(ctx, cl, goAnyCreds, "google", sq)
			if err != nil || out.Partial || out.Cost != (c.SEOCost{Units: 2}) || len(out.Items) != 15 || fmt.Sprint(calls) != "[0 10]" {
				t.Fatalf("out %+v calls %v err %v", out, calls, err)
			}
			for i, item := range out.Items {
				if item.Position != i+1 || item.Domain != "example.com" || item.Title != "Article" || item.URL != fmt.Sprintf("https://www.example.com/%d", i+1) {
					t.Fatalf("wrong item %+v", item)
				}
			}
		})
	}
}

func TestGoAnyAPIStableSERPEdges(t *testing.T) {
	base := c.SERPQuery{Keyword: "example", Country: "US", Device: "desktop", Depth: 100}
	g := GoAnyAPI{}
	for _, tt := range []struct {
		name        string
		next        any
		rows        int
		wantPartial bool
	}{
		{"explicit exhausted", false, 2, false}, {"valid empty", false, 0, false}, {"unknown page count", nil, 3, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			n := 0
			cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) {
				n++
				json.NewEncoder(w).Encode(goAnyResult(r, 0, goAnyRows(0, tt.rows), tt.next, nil))
			})
			out, err := g.SERP(ctx, cl, goAnyCreds, "", base)
			if n != 1 || err != nil || out.Partial != tt.wantPartial || len(out.Items) != tt.rows || out.Cost != (c.SEOCost{Units: 1, Estimated: true}) {
				t.Fatalf("out %+v n %d err %v", out, n, err)
			}
		})
	}
	t.Run("bounded depth", func(t *testing.T) {
		n := 0
		cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) {
			start := n * 10
			n++
			json.NewEncoder(w).Encode(goAnyResult(r, start, goAnyRows(start, 10), true, 1))
		})
		out, err := g.SERP(ctx, cl, goAnyCreds, "google", base)
		if n != 10 || err != nil || out.Partial || len(out.Items) != 100 || out.Cost.Units != 10 {
			t.Fatalf("n %d out %+v err %v", n, out, err)
		}
	})
	t.Run("second page failed", func(t *testing.T) {
		n := 0
		cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) {
			n++
			if n == 2 {
				w.WriteHeader(402)
				return
			}
			json.NewEncoder(w).Encode(goAnyResult(r, 0, goAnyRows(0, 10), true, 1))
		})
		out, err := g.SERP(ctx, cl, goAnyCreds, "google", base)
		if n != 2 || !out.Partial || err == nil || c.KindOf(err) != c.ErrQuota || out.Cost != (c.SEOCost{Units: 1}) {
			t.Fatalf("n %d out %+v err %v", n, out, err)
		}
	})
	t.Run("malformed paid page", func(t *testing.T) {
		cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) {
			io.WriteString(w, `{"code":"ok","data":{"costCredits":1,"endpoint":"serp-stable","result":{}}}`)
		})
		out, err := g.SERP(ctx, cl, goAnyCreds, "google", base)
		if err == nil || !out.Partial || out.Cost != (c.SEOCost{Units: 1}) {
			t.Fatalf("%+v %v", out, err)
		}
	})
	t.Run("redirect row never resolved by Outflare", func(t *testing.T) {
		cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) {
			rows := goAnyRows(0, 2)
			rows[0]["url"] = "https://www.google.com/goto?url=token"
			json.NewEncoder(w).Encode(goAnyResult(r, 0, rows, false, 1))
		})
		out, err := g.SERP(ctx, cl, goAnyCreds, "", base)
		if err != nil || !out.Partial || len(out.Items) != 1 || out.Items[0].Position != 2 {
			t.Fatalf("%+v %v", out, err)
		}
	})
	t.Run("ambiguous restarted rank after short page", func(t *testing.T) {
		n := 0
		cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) {
			start := n * 10
			n++
			rows := goAnyRows(start, 3)
			for i := range rows {
				rows[i]["rank"] = i + 1
			}
			json.NewEncoder(w).Encode(goAnyResult(r, start, rows, true, 1))
		})
		out, err := g.SERP(ctx, cl, goAnyCreds, "google", base)
		if err != nil || !out.Partial || n != 2 || len(out.Items) != 3 || out.Cost.Units != 2 {
			t.Fatalf("%+v n=%d err=%v", out, n, err)
		}
	})
	t.Run("mismatched effective offset", func(t *testing.T) {
		cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) {
			json.NewEncoder(w).Encode(goAnyResult(r, 0, goAnyRows(0, 10), true, 1))
		})
		out, err := g.SERP(ctx, cl, goAnyCreds, "google", base)
		if err == nil || !out.Partial || out.Cost.Units != 2 || len(out.Items) != 10 {
			t.Fatalf("%+v %v", out, err)
		}
	})
	t.Run("invalid before billing", func(t *testing.T) {
		cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected billed request") })
		for _, sq := range []c.SERPQuery{{}, {Keyword: "test", Country: "ZZ"}, {Keyword: "test", Device: "tablet"}, {Keyword: "test", Depth: 101}} {
			if _, err := g.SERP(ctx, cl, goAnyCreds, "google", sq); err == nil || c.KindOf(err) != c.ErrInvalid {
				t.Fatalf("validation %+v: %v", sq, err)
			}
		}
		if _, err := g.SERP(ctx, cl, goAnyCreds, "bing", base); err == nil || c.KindOf(err) != c.ErrInvalid {
			t.Fatalf("wrong engine: %v", err)
		}
	})
}

func TestGoAnyAPISERPRetryOnlyRejectedPage(t *testing.T) {
	t.Parallel()
	clocks := map[string]func() string{
		"HTTP date":             func() string { return time.Now().UTC().Add(2 * time.Second).Format(http.TimeFormat) },
		"malformed retry-after": func() string { return "invalid" },
	}
	for name, header := range clocks {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var starts []int
			var earliest time.Time
			cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v1/serp-stable" {
					t.Errorf("unexpected edition %q", r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				start, _ := strconv.Atoi(r.URL.Query().Get("start"))
				starts = append(starts, start)
				if len(starts) == 3 {
					h := header()
					earliest, _ = http.ParseTime(h)
					if earliest.IsZero() {
						earliest = time.Now().Add(950 * time.Millisecond)
					}
					w.Header().Set("Retry-After", h)
					w.WriteHeader(http.StatusTooManyRequests)
					return
				}
				if len(starts) == 4 && time.Now().Before(earliest) {
					t.Error("retried the page too soon")
				}
				json.NewEncoder(w).Encode(goAnyResult(r, start, goAnyRows(start, 10), start < 30, 1))
			})
			out, err := (GoAnyAPI{}).SERP(ctx, cl, goAnyCreds, "", c.SERPQuery{Keyword: "trial", Depth: 40})
			if err != nil || out.Partial || out.Cost.Units != 4 || len(out.Items) != 40 || fmt.Sprint(starts) != "[0 10 20 20 30]" {
				t.Fatalf("out %+v starts %v err %v", out, starts, err)
			}
		})
	}
}

func TestGoAnyAPISERPStopsOnLimit(t *testing.T) {
	for _, tt := range []struct {
		name, header string
		page         int
		wantStarts   string
		wantError    bool
	}{
		{"second page still limited", "1", 10, "[0 10 10]", false},
		{"long delay does not retry early", "180", 10, "[0 10]", false},
		{"first page unavailable is an error", "180", 0, "[0]", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var starts []int
			cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) {
				start, _ := strconv.Atoi(r.URL.Query().Get("start"))
				starts = append(starts, start)
				if start == tt.page {
					w.Header().Set("Retry-After", tt.header)
					w.WriteHeader(429)
					return
				}
				json.NewEncoder(w).Encode(goAnyResult(r, start, goAnyRows(start, 10), true, 1))
			})
			out, err := (GoAnyAPI{}).SERP(ctx, cl, goAnyCreds, "google", c.SERPQuery{Keyword: "trial", Depth: 30})
			if (err != nil) != tt.wantError || (err != nil && !c.IsThrottled(err)) || !out.Partial ||
				len(out.Items) != tt.page || out.Cost.Units != float64(tt.page/10) || fmt.Sprint(starts) != tt.wantStarts {
				t.Fatalf("out %+v starts %v err %v", out, starts, err)
			}
		})
	}
}

func TestGoAnyAPISERPDoesNotReplayUncertainFailures(t *testing.T) {
	for _, status := range []int{http.StatusPaymentRequired, http.StatusBadGateway, 0} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			var calls atomic.Int32
			cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					json.NewEncoder(w).Encode(goAnyResult(r, 0, goAnyRows(0, 10), true, 1))
					return
				}
				if status == 0 { // no answer before the client's timeout
					<-r.Context().Done()
					return
				}
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(status)
			})
			cl.HTTP = &http.Client{Timeout: 300 * time.Millisecond}
			out, err := (GoAnyAPI{}).SERP(ctx, cl, goAnyCreds, "", c.SERPQuery{Keyword: "trial", Depth: 20})
			if n := calls.Load(); n != 2 || err == nil || !out.Partial || len(out.Items) != 10 || out.Cost.Units != 1 ||
				(status == 0 && !c.IsTimeout(err)) {
				t.Fatalf("out %+v requests %d err %v", out, n, err)
			}
		})
	}
}

func TestGoAnyAPISERPCancelDuringBackoff(t *testing.T) {
	cancelCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	limited := make(chan struct{})
	n := 0
	cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) {
		n++
		if n == 1 {
			json.NewEncoder(w).Encode(goAnyResult(r, 0, goAnyRows(0, 10), true, 1))
			return
		}
		w.Header().Set("Retry-After", "2")
		w.WriteHeader(429)
		if n == 2 {
			close(limited)
		}
	})
	go func() {
		<-limited
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()
	out, err := (GoAnyAPI{}).SERP(cancelCtx, cl, goAnyCreds, "", c.SERPQuery{Keyword: "trial", Depth: 30})
	if !errors.Is(err, context.Canceled) || n != 2 || !out.Partial || len(out.Items) != 10 || out.Cost.Units != 1 {
		t.Fatalf("out %+v requests %d err %v", out, n, err)
	}
}

func TestGoAnyAPINoKeyOrRedirect(t *testing.T) {
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { t.Error("the redirect was followed") }))
	t.Cleanup(other.Close)
	n := 0
	cl := goAnyFake(t, func(w http.ResponseWriter, r *http.Request) { n++; http.Redirect(w, r, other.URL, 302) })
	g := GoAnyAPI{}
	if _, err := g.Test(context.Background(), cl, nil); c.KindOf(err) != c.ErrAuth || n != 0 {
		t.Fatal("missing key did not fail locally")
	}
	if _, err := g.Test(context.Background(), cl, goAnyCreds); err == nil || n != 1 {
		t.Fatal("provider redirect did not fail")
	}
}
