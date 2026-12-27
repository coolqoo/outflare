package seo

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	c "github.com/outflareai/outflare/engine/internal/connectors"
)

// GoAnyAPI reads the backlink overview and the Stable edition of Google
// SERP, using only the key of this connection. Other editions have their
// own prices and wire formats; never retry with a different edition.
type GoAnyAPI struct{}

const (
	goAnyOrigin          = "https://api.goanyapi.com"
	goAnyOverviewCredits = 4
	goAnyPageCredits     = 1
	goAnyMaxThrottleWait = 3 * time.Second
)

func (GoAnyAPI) Definition() c.Definition {
	d := def("goanyapi", "GoAnyAPI", "https://goanyapi.com", "https://goanyapi.com/docs", "https://goanyapi.com",
		"Google organic search results, rank tracking and a domain's link totals, using your GoAnyAPI credits.",
		"Reads Google Stable results by country and device, and domain rating, total backlinks and referring domains. "+
			"It does not provide domain keyword rankings, organic traffic, competitor or page reports, individual link history, or AI visibility in Outflare. "+
			"Testing the key only checks your credit balance. Usage is recorded in credits, not dollars.",
		"1 credit per successful Google Stable results page; 4 for a non-empty domain overview", []c.Field{
			{Name: "api_key", Label: "API key", Secret: true, Help: "Use the API key from your own GoAnyAPI account."},
		})
	d.Capabilities = append(d.Capabilities, c.CapSERP)
	return d
}

func (GoAnyAPI) SEOReports() []string  { return []string{c.SEOOverview} }
func (GoAnyAPI) SERPEngines() []string { return []string{"google"} }

func (GoAnyAPI) Estimate(q c.SEOQuery) c.SEOCost {
	if q.Report == c.SEOOverview {
		return c.SEOCost{Units: goAnyOverviewCredits, Estimated: true}
	}
	return c.SEOCost{}
}

func (GoAnyAPI) EstimateSERP(q c.SERPQuery) c.SEOCost {
	return c.SEOCost{Units: float64(serpPages(q.Depth) * goAnyPageCredits), Estimated: true}
}

// get decodes the envelope separately so a billed HTTP 200 is accounted
// for even when its report data cannot be used. No provider error body
// (which can quote the query or credentials) leaves this connector.
func (GoAnyAPI) get(ctx context.Context, cl *c.Client, creds c.Creds, path string, params url.Values, fallback float64, dst any) (c.SEOCost, error) {
	var cost c.SEOCost
	key := strings.TrimSpace(creds["api_key"])
	if key == "" {
		return cost, c.Errf(c.ErrAuth, "GoAnyAPI needs an API key")
	}
	u := cl.Base("goanyapi", goAnyOrigin) + "/api/v1/" + path
	if len(params) > 0 {
		u += "?" + params.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return cost, c.Errf(c.ErrInvalid, "invalid GoAnyAPI address")
	}
	req.Header.Set("Authorization", "Bearer "+key)

	// Never forward a key on a redirect, including to a subdomain.
	h := *http.DefaultClient
	if cl != nil && cl.HTTP != nil {
		h = *cl.HTTP
	}
	if h.Timeout == 0 {
		h.Timeout = 45 * time.Second
	}
	h.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	var env struct {
		Code string          `json:"code"`
		Data json.RawMessage `json:"data"`
	}
	httpClient := &c.Client{HTTP: &h}
	status, err := c.DoJSONRateLimited(ctx, httpClient, "GoAnyAPI", req, &env, 0)
	// Stable bills successful pages (even cached ones), but not a rejected
	// request. Retry only this page, once, on a confirmed HTTP rate limit.
	// Never replay a timeout, a charged page, or another edition.
	if path == "serp-stable" && status == http.StatusTooManyRequests && c.IsThrottled(err) {
		pause, _ := c.IsBusy(err)
		if pause <= 0 {
			pause = time.Second // one default account rate-limit window
		}
		deadline, timed := ctx.Deadline()
		if pause <= goAnyMaxThrottleWait && (!timed || time.Until(deadline) > pause) {
			timer := time.NewTimer(pause)
			select {
			case <-ctx.Done():
				timer.Stop()
				return cost, ctx.Err()
			case <-timer.C:
			}
			status, err = c.DoJSONRateLimited(ctx, httpClient, "GoAnyAPI", req, &env, 0)
		}
	}
	if err != nil {
		if status == 0 {
			if ctx.Err() != nil {
				return cost, ctx.Err()
			}
			if c.IsTimeout(err) {
				return cost, c.TimedOutf("timed out reaching GoAnyAPI")
			}
			return cost, c.Errf(c.ErrUnavailable, "could not reach GoAnyAPI")
		}
		if status >= 300 && status != http.StatusTooManyRequests {
			return cost, c.HTTPError("GoAnyAPI", status, "")
		}
		return cost, err
	}
	if env.Code != "ok" {
		switch env.Code {
		case "invalid_api_key", "invalid_api_key_owner", "missing_api_key":
			return cost, c.Errf(c.ErrAuth, "GoAnyAPI refused the API key")
		case "insufficient_credits":
			return cost, c.Errf(c.ErrQuota, "GoAnyAPI has insufficient credits")
		case "rate_limit_exceeded":
			return cost, c.Throttledf(0, "GoAnyAPI asked for fewer requests")
		case "invalid_params":
			return cost, c.Errf(c.ErrInvalid, "GoAnyAPI refused the request parameters")
		default:
			return cost, c.Errf(c.ErrUnavailable, "GoAnyAPI did not return a successful response")
		}
	}
	var bill struct {
		Credits *float64 `json:"costCredits"`
	}
	// A settled amount (including zero) takes precedence over the price
	// list. The overview caller classifies missing prices after decoding
	// the data because an empty backlink result, unlike an empty SERP, is free.
	cost = c.SEOCost{Units: fallback, Estimated: true}
	if json.Unmarshal(env.Data, &bill) != nil || (bill.Credits != nil && *bill.Credits < 0) {
		return cost, c.Errf(c.ErrUnavailable, "invalid GoAnyAPI billing data")
	}
	if bill.Credits != nil {
		cost = c.SEOCost{Units: *bill.Credits}
	}
	if len(env.Data) == 0 || string(env.Data) == "null" || json.Unmarshal(env.Data, dst) != nil {
		return cost, c.Errf(c.ErrUnavailable, "GoAnyAPI returned invalid data")
	}
	return cost, nil
}

func (g GoAnyAPI) Test(ctx context.Context, cl *c.Client, creds c.Creds) (c.Account, error) {
	var data struct {
		Remaining *float64 `json:"remainingCredits"`
	}
	if _, err := g.get(ctx, cl, creds, "credits/balance", nil, 0, &data); err != nil {
		return c.Account{}, err
	}
	if data.Remaining == nil || *data.Remaining < 0 {
		return c.Account{}, c.Errf(c.ErrUnavailable, "GoAnyAPI did not return a valid credit balance")
	}
	return c.Account{Name: "GoAnyAPI", Credits: data.Remaining}, nil
}

func (g GoAnyAPI) SEOReport(ctx context.Context, cl *c.Client, creds c.Creds, q c.SEOQuery) (c.SEOReport, error) {
	rep := c.SEOReport{Report: q.Report, Target: q.Target, Country: q.Country}
	if q.Report != c.SEOOverview {
		return rep, c.Errf(c.ErrInvalid, "GoAnyAPI supports only the domain overview report")
	}
	var data struct {
		Endpoint      string   `json:"endpoint"`
		Domain        string   `json:"domain"`
		Rating        *float64 `json:"domainRating"`
		Links         *float64 `json:"backlinks"`
		RefDomains    *float64 `json:"refdomains"`
		FollowLinks   *float64 `json:"dofollowBacklinks"`
		FollowDomains *float64 `json:"dofollowRefdomains"`
		TopBacklinks  []struct {
			From string `json:"urlFrom"`
			To   string `json:"urlTo"`
		} `json:"topBacklinks"`
	}
	var err error
	rep.Cost, err = g.get(ctx, cl, creds, "backlink", url.Values{"domain": {q.Target}}, 0, &data)
	if err != nil {
		return rep, err
	}
	if data.Endpoint != "backlink" || !strings.EqualFold(data.Domain, q.Target) {
		return rep, c.Errf(c.ErrUnavailable, "GoAnyAPI returned an overview for a different domain or endpoint")
	}
	// Numeric zero is a real metric, not the absence of one. An explicit
	// empty list with no metrics is the provider's no-data case. A missing
	// list and missing metrics do not establish either a result or a fee.
	hasData := false
	for _, metric := range []*float64{data.Rating, data.Links, data.RefDomains, data.FollowLinks, data.FollowDomains} {
		if metric != nil {
			if *metric < 0 {
				return rep, c.Errf(c.ErrUnavailable, "GoAnyAPI returned an invalid overview metric")
			}
			hasData = true
		}
	}
	if !hasData {
		for _, link := range data.TopBacklinks {
			if link.From != "" && link.To != "" {
				hasData = true
				break
			}
		}
		if !hasData && (data.TopBacklinks == nil || len(data.TopBacklinks) != 0) {
			return rep, c.Errf(c.ErrUnavailable, "GoAnyAPI returned neither overview metrics nor a valid backlink list")
		}
	}
	if rep.Cost.Estimated && hasData {
		rep.Cost.Units = goAnyOverviewCredits
	}
	rep.Totals = c.SEOMetrics{DomainRating: data.Rating, Backlinks: data.Links, ReferringDomains: data.RefDomains}
	rep.Notes = []string{"Link metrics are worldwide. This overview does not report organic keywords or traffic."}
	return rep, nil
}

type goAnyPage struct {
	Endpoint string `json:"endpoint"`
	Result   struct {
		Params struct {
			Start    *int   `json:"start"`
			Country  string `json:"gl"`
			Language string `json:"hl"`
			Device   string `json:"device"`
		} `json:"search_parameters"`
		Next  *bool `json:"has_next_page"`
		Items []struct {
			Type  string `json:"type"`
			Rank  int    `json:"rank"`
			URL   string `json:"url"`
			Title string `json:"title"`
		} `json:"results"`
	} `json:"result"`
}

// SERP reads at most the number of pages in the estimate. A missing
// has_next_page means "unknown", not "keep paying for pages".
func (g GoAnyAPI) SERP(ctx context.Context, cl *c.Client, creds c.Creds, engine string, q c.SERPQuery) (c.SERPResult, error) {
	out := c.SERPResult{Engine: "google", Items: []c.SERPItem{}}
	if engine != "" && engine != "google" {
		return out, c.Errf(c.ErrInvalid, "GoAnyAPI here reads Google only")
	}
	q.Keyword = strings.TrimSpace(q.Keyword)
	if q.Keyword == "" || len(q.Keyword) > 8192 {
		return out, c.Errf(c.ErrInvalid, "GoAnyAPI needs a query of 1 to 8192 bytes")
	}
	if q.Device == "" {
		q.Device = "desktop"
	}
	if q.Device != "desktop" && q.Device != "mobile" {
		return out, c.Errf(c.ErrInvalid, "device is desktop or mobile")
	}
	q.Country = strings.ToUpper(q.Country)
	if q.Country == "" {
		q.Country = "US"
	}
	loc, ok := locations[q.Country]
	if !ok {
		return out, c.Errf(c.ErrInvalid, "GoAnyAPI here does not cover that country")
	}
	depth := max(q.Depth, 10)
	if depth > 100 {
		return out, c.Errf(c.ErrInvalid, "depth is 10 to 100 results")
	}
	v := url.Values{"query": {q.Keyword}, "gl": {strings.ToLower(q.Country)}, "hl": {loc.lang}, "device": {q.Device}, "resolve_goto": {"true"}}

	seen := make(map[int]bool)
	urls := make(map[string]bool)
	for start := 0; start < depth; start += 10 {
		v.Set("start", strconv.Itoa(start))
		var page goAnyPage
		cost, err := g.get(ctx, cl, creds, "serp-stable", v, goAnyPageCredits, &page)
		out.Cost = out.Cost.Add(cost)
		if err != nil {
			out.Partial = true
			// Do not throw away already-paid, usable ranks when a later
			// page stays rate-limited. Partial tells rank tracking not to
			// persist an absent site as "not ranked".
			if c.IsThrottled(err) && len(out.Items) > 0 && ctx.Err() == nil {
				break
			}
			return out, err
		}
		r := page.Result
		if page.Endpoint != "serp-stable" || r.Items == nil || r.Params.Start == nil || *r.Params.Start != start ||
			!strings.EqualFold(r.Params.Country, q.Country) || !strings.EqualFold(r.Params.Language, loc.lang) || r.Params.Device != q.Device {
			out.Partial = true
			return out, c.Errf(c.ErrUnavailable, "GoAnyAPI returned a different results page or search locale than requested")
		}
		// The first page is unambiguous. A later page can report either
		// absolute organic ranks or 1..10 within that page. Translate a
		// page-local sequence only when previous ranks cover its offset.
		pageLocal := start > 0 && len(r.Items) > 0
		for _, item := range r.Items {
			if item.Type == "organic" && item.Rank > 10 {
				pageLocal = false
				break
			}
		}
		if pageLocal {
			for n := 1; n <= start; n++ {
				if !seen[n] {
					out.Partial = true
					break
				}
			}
			if out.Partial {
				break
			}
		}
		for _, item := range r.Items {
			if item.Type != "organic" {
				continue
			}
			pos := item.Rank
			if pos <= 0 {
				out.Partial = true
				continue
			}
			if pageLocal {
				pos += start
			}
			if pos > depth {
				continue
			}
			if pos <= start || seen[pos] || urls[item.URL] {
				out.Partial = true
				continue
			}
			u, e := url.Parse(item.URL)
			if e != nil || u.User != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || c.IsGoogleRedirect(item.URL) {
				out.Partial = true
				continue
			}
			urls[item.URL] = true
			seen[pos] = true
			out.Items = append(out.Items, c.SERPItem{Position: pos, URL: u.String(), Domain: c.ResultDomain(u.String()), Title: strings.TrimSpace(item.Title)})
		}

		if r.Next == nil || !*r.Next || start+10 >= depth {
			if (r.Next == nil || *r.Next) && len(seen) < depth {
				out.Partial = true
			}
			break
		}
	}
	sort.Slice(out.Items, func(i, j int) bool { return out.Items[i].Position < out.Items[j].Position })
	for i, item := range out.Items {
		if item.Position != i+1 {
			out.Partial = true
			break
		}
	}
	return out, nil
}
