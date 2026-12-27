package api_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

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
