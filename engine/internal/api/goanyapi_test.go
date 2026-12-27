package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/jobs"
	"github.com/outflareai/outflare/engine/internal/ranks"
	"github.com/outflareai/outflare/engine/internal/seosync"
)

func TestGoAnyAPISelectionAndBilling(t *testing.T) {
	e := freshEnv(t)
	ctx := context.Background()
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	var balance, pages, links atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var data map[string]any
		q := r.URL.Query()
		switch r.URL.Path {
		case "/api/v1/credits/balance":
			balance.Add(1)
			data = map[string]any{"remainingCredits": 100}
		case "/api/v1/backlink":
			links.Add(1)
			data = map[string]any{"endpoint": "backlink", "domain": q.Get("domain"), "domainRating": 31, "backlinks": 250, "refdomains": 42, "costCredits": 4}
			if q.Get("domain") == "invaliddata.example" {
				data["domain"] = "different.example"
			}
		case "/api/v1/serp-stable":
			pages.Add(1)
			if q.Get("start") == "10" {
				http.Error(w, "not available", http.StatusServiceUnavailable)
				return
			}
			data = map[string]any{"endpoint": "serp-stable", "costCredits": 1, "result": map[string]any{
				"search_parameters": map[string]any{"start": 0, "gl": q.Get("gl"), "hl": q.Get("hl"), "device": q.Get("device")},
				"has_next_page":     q.Get("query") == "second page fails",
				"results":           []map[string]any{{"type": "organic", "rank": 1, "url": "https://north.example/guide", "title": "Guide"}},
			}}
		default:
			t.Errorf("unexpected request: %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"code": "ok", "data": data})
	}))
	t.Cleanup(srv.Close)
	e.integrations.Client.BaseURLs["goanyapi"] = srv.URL
	north := owner.must(201, "POST", base+"/brands", map[string]any{"name": "North", "website": "north.example"})["id"].(string)
	south := owner.must(201, "POST", base+"/brands", map[string]any{"name": "South", "website": "south.example"})["id"].(string)
	apiKey := "goanyapi-test-not-a-real-key"
	gn := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": "goanyapi", "brand_id": north, "credentials": map[string]string{"api_key": apiKey}})["id"].(string)
	seo := base + "/seo/" + gn
	search := "/v1/brands/" + north + "/search-results"
	if balance.Load() != 1 || pages.Load() != 0 || links.Load() != 0 {
		t.Fatalf("connect must only test balance: %d/%d/%d", balance.Load(), pages.Load(), links.Load())
	}
	var jobCount int
	jobsForKey := func() int {
		t.Helper()
		if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE kind='seo.sync' AND payload->>'integration_id'=$1`, gn).Scan(&jobCount); err != nil {
			t.Fatal(err)
		}
		return jobCount
	}
	if jobsForKey() != 0 {
		t.Fatal("connect queued paid snapshots")
	}
	set := owner.must(200, "PUT", seo+"/settings", map[string]any{"domains": []string{"north.example"}})
	if set["sync"] != "off" || set["budget"].(map[string]any)["unit"] != "API unit" || set["budget"].(map[string]any)["limit"] != 100.0 || jobsForKey() != 0 {
		t.Fatalf("default or settings started spending: %#v", set)
	}
	owner.must(200, "PATCH", base+"/integrations/"+gn, map[string]any{"config": map[string]any{}})
	syncer := &seosync.Syncer{Pool: e.pool, Store: e.integrations, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if err := syncer.QueueDue(ctx); err != nil || jobsForKey() != 0 {
		t.Fatalf("scheduling after config reset: jobs=%d err=%v", jobCount, err)
	}
	// A saved opt-in schedules the first read; switching it off again
	// before the job runs must not send even the first paid request.
	owner.must(200, "PUT", seo+"/settings", map[string]any{"sync": "weekly"})
	if jobsForKey() == 0 {
		t.Fatal("explicit weekly opt-in did not schedule the new site")
	}
	owner.must(200, "PUT", seo+"/settings", map[string]any{"sync": "off"})
	queue := jobs.New(e.pool, syncer.Log)
	syncer.Register(queue)
	queue.PollInterval = 20 * time.Millisecond
	jctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); _ = queue.Run(jctx, 1) }()
	t.Cleanup(func() { cancel(); <-done })
	for until := time.Now().Add(8 * time.Second); ; {
		var completed bool
		if err := e.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM jobs WHERE kind='seo.sync' AND payload->>'integration_id'=$1 AND status='succeeded')`, gn).Scan(&completed); err != nil {
			t.Fatal(err)
		}
		if completed {
			break
		}
		if time.Now().After(until) {
			t.Fatal("disabled queued snapshot did not drain")
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
	if links.Load() != 0 || pages.Load() != 0 {
		t.Fatal("queued snapshot still billed after opting out")
	}
	owner.must(409, "POST", "/v1/brands/"+south+"/search-results", map[string]any{"query": "guide", "integration_id": gn})
	owner.must(400, "POST", search, map[string]any{"query": "guide"})
	estimate := owner.must(200, "POST", search, map[string]any{"query": "guide", "depth": 20, "integration_id": gn, "estimate_only": true})
	if estimate["estimate"] != 2.0 || estimate["budget"].(map[string]any)["spent"] != 0.0 || pages.Load() != 0 {
		t.Fatalf("bad estimate: %v", estimate)
	}
	site := owner.must(201, "POST", base+"/seo-sites", map[string]any{"url": "https://north.example", "brand_id": north})["id"].(string)
	other := owner.must(201, "POST", base+"/seo-sites", map[string]any{"url": "https://south.example", "brand_id": south})["id"].(string)
	rankRoute := base + "/seo-sites/" + site + "/rankings"
	owner.must(400, "POST", base+"/seo-sites/"+other+"/rankings", map[string]any{"keywords": []string{"wrong brand"}, "integration_id": gn})
	view := owner.must(200, "GET", rankRoute, nil)
	if view["connection"] != nil || len(view["connections"].([]any)) != 1 {
		t.Fatalf("wrong default source: %v", view)
	}
	row := owner.must(201, "POST", rankRoute, map[string]any{"keywords": []string{"guide"}})["data"].([]any)[0].(map[string]any)
	if row["integration_id"] != gn {
		t.Fatalf("new keyword did not pin its only source: %v", row)
	}
	dfs := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": "dataforseo", "credentials": map[string]string{"login": "jo", "password": "pw"}})["id"].(string)
	beforeDFS := dataForSEOCalls.Load()
	rankSvc := &ranks.Service{Pool: e.pool, Store: e.integrations, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	check, err := rankSvc.CheckSite(ctx, ws, site, true)
	if err != nil || check.Ranked != 1 || check.CostUSD != 0 || pages.Load() != 1 {
		t.Fatalf("rank check: %+v %v pages=%d", check, err, pages.Load())
	}
	score := owner.must(200, "GET", rankRoute, nil)
	if score["connection"].(map[string]any)["integration_id"] != dfs || score["data"].([]any)[0].(map[string]any)["integration_id"] != gn {
		t.Fatalf("pin/default: %+v", score)
	}
	// The first page was billed even when the second fails; it must never be retried on DFS.
	owner.must(502, "POST", search, map[string]any{"query": "second page fails", "integration_id": gn, "depth": 20})
	var spent float64
	spend := func() float64 {
		t.Helper()
		if err := e.pool.QueryRow(ctx, `SELECT coalesce(sum(units),0)::float8 FROM spend_entries WHERE integration_id=$1 AND unit_name='API unit'`, gn).Scan(&spent); err != nil {
			t.Fatal(err)
		}
		return spent
	}
	if spend() != 2 {
		t.Fatalf("successful rank page + page before failure cost: %v", spent)
	}
	owner.must(200, "POST", base+"/integrations/"+gn+"/test", nil)
	n := pages.Load()
	owner.must(200, "PUT", seo+"/settings", map[string]any{"monthly_budget": 2})
	owner.must(402, "POST", search, map[string]any{"query": "blocked", "depth": 10, "integration_id": gn})
	if pages.Load() != n || dataForSEOCalls.Load() != beforeDFS {
		t.Fatal("budget refusal billed an alternative")
	}
	owner.must(200, "PUT", seo+"/settings", map[string]any{"monthly_budget": nil, "domains": []string{"north.example"}})
	owner.must(422, "GET", seo+"/reports/keywords?target=north.example", nil)
	if links.Load() != 0 {
		t.Fatal("unsupported report reached provider")
	}
	run := owner.must(200, "POST", seo+"/sync", nil)
	if links.Load() != 1 || run["unit"] != "API unit" || run["cost"] != 4.0 || len(run["competitors"].([]any)) != 0 || len(run["links"].([]any)) != 0 {
		t.Fatalf("overview-only snapshot: %v links=%d", run, links.Load())
	}
	owner.must(502, "GET", seo+"/reports/overview?target=invaliddata.example", nil)
	if spend() != 10 {
		t.Fatalf("billed malformed overview lost spend: %v", spent)
	}
	owner.must(200, "POST", base+"/integrations/"+gn+"/test", nil)
	// A revoked pin fails on its own brand rather than falling through to DFS.
	owner.must(200, "PATCH", base+"/integrations/"+gn, map[string]any{"brand_id": south, "brand_kind": "brand"})
	if _, err = e.pool.Exec(ctx, `UPDATE tracked_keywords SET last_checked_at=NULL WHERE id=$1`, row["id"]); err != nil {
		t.Fatal(err)
	}
	if check, err = rankSvc.CheckSite(ctx, ws, site, true); err == nil || check.Failed != 1 || pages.Load() != n || dataForSEOCalls.Load() != beforeDFS {
		t.Fatalf("revoked pin charged provider: %+v %v", check, err)
	}
	// A keyword being pinned concurrently holds a FK key-share lock.
	// Disconnect must wait for it *before* pausing pins (not just when
	// the subsequent DELETE nulls the FK).
	tx, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	var pid int
	if err := tx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid); err != nil {
		t.Fatal(err)
	}
	var concurrent string
	if err := tx.QueryRow(ctx, `INSERT INTO tracked_keywords(workspace_id,site_id,keyword,integration_id) VALUES($1,$2,'during disconnect',$3) RETURNING id::text`, ws, other, gn).Scan(&concurrent); err != nil {
		t.Fatal(err)
	}
	removed := make(chan int, 1)
	go func() { code, _ := owner.do("DELETE", base+"/integrations/"+gn, nil); removed <- code }()
	for until := time.Now().Add(5 * time.Second); ; {
		var waiting bool
		if err := e.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity a WHERE $1::int=ANY(pg_blocking_pids(a.pid)))`, pid).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting {
			break
		}
		if time.Now().After(until) {
			t.Fatal("disconnect did not wait for in-flight pin")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if status := <-removed; status != 204 {
		t.Fatalf("disconnect returned %d", status)
	}
	var safe bool
	if err := e.pool.QueryRow(ctx, `SELECT status='paused' AND integration_id IS NULL FROM tracked_keywords WHERE id=$1`, concurrent).Scan(&safe); err != nil || !safe {
		t.Fatalf("concurrent pin was converted to default: %v %v", safe, err)
	}
	score = owner.must(200, "GET", rankRoute, nil)["data"].([]any)[0].(map[string]any)
	if score["status"] != "paused" || score["integration_id"] != nil || score["position"] != 1.0 {
		t.Fatalf("removed pin lost history or could fall back: %v", score)
	}
	if _, err = rankSvc.CheckSite(ctx, ws, site, true); err != nil || dataForSEOCalls.Load() != beforeDFS {
		t.Fatal("deleted pin silently switched provider")
	}
}

func TestGoAnyAPIOverviewDoesNotReplaceOrganicSeries(t *testing.T) {
	e := freshEnv(t)
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	owner.must(201, "POST", base+"/brands", map[string]any{"name": "North", "website": "north.example"})
	dfs := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": "dataforseo", "credentials": map[string]string{"login": "jo", "password": "pw"}})["id"].(string)
	linkID := owner.must(201, "POST", base+"/integrations", map[string]any{"name": "second test fixture", "connector": "dataforseo", "credentials": map[string]string{"login": "jo", "password": "pw"}})["id"].(string)
	seed := func(id, source string, days int, metrics string) {
		t.Helper()
		if _, err := e.pool.Exec(context.Background(), `INSERT INTO seo_snapshots(workspace_id,integration_id,connector,host,report,key,day,metrics)
			VALUES ($1,$2,$3,'north.example','overview','',$4::date,$5::jsonb)`, ws, id, source, time.Now().UTC().AddDate(0, 0, -days).Format(time.DateOnly), metrics); err != nil {
			t.Fatal(err)
		}
	}
	fetch := func() []any {
		return owner.must(200, "GET", base+"/seo/overview?brand=north", nil)["data"].([]any)[0].(map[string]any)["seo"].([]any)
	}
	seed(linkID, "goanyapi", 14, `{"domain_rating":30,"backlinks":28}`)
	if list := fetch(); len(list) != 1 || list[0].(map[string]any)["backlinks"] != 28.0 || list[0].(map[string]any)["organic_traffic"] != nil {
		t.Fatalf("link-only summary invented organic traffic: %v", list)
	}
	seed(dfs, "dataforseo", 14, `{"organic_traffic":901,"organic_keywords":22,"backlinks":88}`)
	seed(linkID, "goanyapi", 8, `{"domain_rating":40,"backlinks":18}`)
	list := fetch()
	if len(list) != 1 || list[0].(map[string]any)["connector"] != "dataforseo" || list[0].(map[string]any)["organic_traffic"] != 901.0 || list[0].(map[string]any)["backlinks"] != 88.0 {
		t.Fatalf("mixed data sources or replaced organic history: %v", list)
	}
}

// Distinct paid reads on one connection (even in different features/processes)
// must not all pass a check against the same last credits.
func TestGoAnyAPIConcurrentCreditLimits(t *testing.T) {
	e := freshEnv(t)
	ctx := context.Background()
	owner, ws := setupOwner(t, e.h)
	var pages, links atomic.Int32
	entered := make(chan string, 8)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		var data map[string]any
		switch r.URL.Path {
		case "/api/v1/credits/balance":
			data = map[string]any{"remainingCredits": 100}
		case "/api/v1/serp-stable", "/api/v1/backlink":
			paid := r.URL.Path == "/api/v1/serp-stable"
			name := q.Get("domain")
			if paid {
				pages.Add(1)
				name = q.Get("query")
			} else {
				links.Add(1)
			}
			if strings.HasPrefix(name, "hold") {
				entered <- name
				select {
				case <-release:
				case <-r.Context().Done():
					return
				}
			}
			if name == "cancel second page" && q.Get("start") == "10" {
				entered <- "cancel"
				<-r.Context().Done()
				return
			}
			if paid {
				data = map[string]any{"endpoint": "serp-stable", "costCredits": 1, "result": map[string]any{
					"search_parameters": map[string]any{"start": 0, "gl": q.Get("gl"), "hl": q.Get("hl"), "device": q.Get("device")},
					"has_next_page":     name == "cancel second page",
					"results":           []map[string]any{{"type": "organic", "rank": 1, "url": "https://north.example/guide"}},
				}}
			} else {
				data = map[string]any{"endpoint": "backlink", "domain": name, "domainRating": 30, "backlinks": 2, "refdomains": 1, "costCredits": 4}
			}
		default:
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"code": "ok", "data": data})
	}))
	t.Cleanup(srv.Close)
	// Unblock any provider handler on a failed assertion before closing the server.
	t.Cleanup(func() { close(release) })
	e.integrations.Client.BaseURLs["goanyapi"] = srv.URL
	base := "/v1/workspaces/" + ws
	brand := owner.must(201, "POST", base+"/brands", map[string]any{"name": "North", "website": "north.example"})["id"].(string)
	id := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": "goanyapi", "brand_id": brand, "credentials": map[string]string{"api_key": "mock-goanyapi-key"}})["id"].(string)
	settings := base + "/seo/" + id + "/settings"
	search := "/v1/brands/" + brand + "/search-results"
	open := func() *connectors.Opened {
		t.Helper()
		o, err := e.integrations.Open(ctx, e.pool, ws, id)
		if err != nil {
			t.Fatal(err)
		}
		return o
	}
	searchBody := func(kw string, depth int) map[string]any {
		return map[string]any{"query": kw, "depth": depth, "integration_id": id}
	}
	request := func(method, path string, body any) func() int {
		c := *owner // each goroutine owns its cookie jar
		return func() int { code, _ := c.do(method, path, body); return code }
	}
	start := func(f func() int) <-chan int {
		done := make(chan int, 1)
		go func() { done <- f() }()
		return done
	}
	got := func(done <-chan int, want int) {
		t.Helper()
		select {
		case code := <-done:
			if code != want {
				t.Fatalf("got status %d, want %d", code, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("paid read did not finish")
		}
	}
	waitProvider := func(want string) {
		t.Helper()
		select {
		case tag := <-entered:
			if tag != want {
				t.Fatalf("unexpected provider call: got %q, want %q", tag, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("provider never received %q", want)
		}
	}
	used := func(want float64) {
		t.Helper()
		var sum float64
		if err := e.pool.QueryRow(ctx, `SELECT COALESCE(sum(units),0)::float8 FROM spend_entries WHERE workspace_id=$1 AND integration_id=$2 AND unit_name='API unit'`, ws, id).Scan(&sum); err != nil || sum != want {
			t.Fatalf("ledger: got %v, want %v (%v)", sum, want, err)
		}
	}
	waitOnBudget := func(second <-chan int) {
		t.Helper()
		for until := time.Now().Add(5 * time.Second); time.Now().Before(until); {
			select {
			case code := <-second:
				t.Fatalf("concurrent request returned %d before the first settled", code)
			default:
			}
			var waiting bool
			if err := e.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database()
				AND wait_event_type='Lock' AND query LIKE '%FOR NO KEY UPDATE%' AND query LIKE '%goanyapi%')`).Scan(&waiting); err != nil {
				t.Fatal(err)
			}
			if waiting {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatal("concurrent paid request did not wait on the integration")
	}
	run := func(tag string, first, second func() int) {
		t.Helper()
		a := start(first)
		waitProvider(tag)
		b := start(second)
		waitOnBudget(b)
		release <- struct{}{}
		got(a, 200)
		got(b, 402)
	}

	owner.must(200, "PUT", settings, map[string]any{"monthly_budget": 1})
	run("hold search", request("POST", search, searchBody("hold search", 10)), request("POST", search, searchBody("another query", 10)))
	used(1)
	owner.must(200, "PUT", settings, map[string]any{"monthly_budget": 5})
	run("hold.example", request("GET", base+"/seo/"+id+"/reports/overview?target=hold.example", nil), request("POST", search, searchBody("overlap overview", 10)))
	used(5)
	// A cached overview still works at the limit without another provider call.
	cached := owner.must(200, "GET", base+"/seo/"+id+"/reports/overview?target=hold.example", nil)
	if cached["cached"] != true || links.Load() != 1 {
		t.Fatalf("cache at cap: cached=%v, paid=%d", cached["cached"], links.Load())
	}

	owner.must(200, "PUT", settings, map[string]any{"monthly_budget": 15})
	site := owner.must(201, "POST", base+"/seo-sites", map[string]any{"url": "https://north.example", "brand_id": brand})["id"].(string)
	owner.must(201, "POST", base+"/seo-sites/"+site+"/rankings", map[string]any{"keywords": []string{"hold rank"}, "integration_id": id})
	// A separate worker pool demonstrates that the limit is not process-local.
	worker, err := pgxpool.New(ctx, os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(worker.Close)
	ranker := ranks.Service{Pool: worker, Store: e.integrations, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	run("hold rank", func() int {
		if _, err := ranker.CheckSite(ctx, ws, site, true); err != nil {
			t.Errorf("rank check: %v", err)
			return 500
		}
		return 200
	}, request("POST", search, searchBody("overlap rank", 100)))
	if pages.Load() != 2 || links.Load() != 1 {
		t.Fatalf("blocked reads reached provider: pages=%d links=%d", pages.Load(), links.Load())
	}
	used(6)

	// Client disconnect midway through a multi-page operation: book page
	// one, release the lock, and allow a subsequent affordable search.
	o := open()
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := start(func() int {
		_, err := ranks.Search(callCtx, worker, e.integrations, o, ranks.SearchQuery{SERPQuery: connectors.SERPQuery{Keyword: "cancel second page", Depth: 20}})
		if !errors.Is(err, context.Canceled) {
			t.Errorf("canceled search: %v", err)
			return 500
		}
		return 200
	})
	waitProvider("cancel")
	cancel()
	got(done, 200)
	used(7)
	owner.must(200, "PUT", settings, map[string]any{"monthly_budget": 8})
	owner.must(200, "POST", search, searchBody("last credit", 10))
	owner.must(402, "POST", search, searchBody("limit reached", 10))
	used(8)

	// A queued request cannot use the old key if an owner's edit commits
	// while it waits, even if it would still be within the limit.
	owner.must(200, "PUT", settings, map[string]any{"monthly_budget": 9})
	stale := open()
	edit, err := e.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer edit.Rollback(ctx) //nolint:errcheck
	if _, err := edit.Exec(ctx, `UPDATE integrations SET updated_at=clock_timestamp() WHERE id=$1`, id); err != nil {
		t.Fatal(err)
	}
	before := pages.Load()
	waiting := start(func() int {
		_, err := ranks.Search(ctx, worker, e.integrations, stale, ranks.SearchQuery{SERPQuery: connectors.SERPQuery{Keyword: "stale request", Depth: 10}})
		if err == nil || connectors.KindOf(err) != connectors.ErrInvalid {
			t.Errorf("stale connection: %v", err)
			return 500
		}
		return 400
	})
	waitOnBudget(waiting)
	if err := edit.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	got(waiting, 400)
	if pages.Load() != before {
		t.Fatal("stale request reached provider")
	}
	used(8)
}
