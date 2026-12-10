package api_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/outflareai/outflare/engine/internal/aivis"
	"github.com/outflareai/outflare/engine/internal/api"
	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/connectors/plugins"
	"github.com/outflareai/outflare/engine/internal/jobs"
	"github.com/outflareai/outflare/engine/internal/lists"
)

func TestConnectorPluginBusinessCapabilities(t *testing.T) {
	ctx := t.Context()
	rt, err := plugins.NewRuntime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close(context.Background()) })
	var search *lists.Service
	e := freshEnvWith(t, func(opts *api.Options) {
		store := opts.Integrations
		store.Plugins = &plugins.Store{Pool: store.Pool, Runtime: rt}
		search = &lists.Service{Pool: store.Pool, Store: store, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
		opts.Lists = search
	})
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	other := owner.must(201, "POST", "/v1/workspaces", map[string]string{"name": "Other workspace"})["id"].(string)
	otherBase := "/v1/workspaces/" + other
	upload := base64.StdEncoding.EncodeToString(testPlugin(t, "engine/internal/api/testdata/businessplugin", "1.0.0"))
	staged := owner.must(201, "POST", base+"/plugins/packages", map[string]string{"upload": upload})
	plugin := owner.must(201, "POST", base+"/plugins", map[string]any{"digest": staged["digest"]})["connector"].(string)
	id := owner.must(201, "POST", base+"/integrations", map[string]any{
		"connector": plugin, "credentials": map[string]string{"api_key": "test_not_a_real_business_key"},
	})["id"].(string)

	// Keep the account platform separate from its connection, including
	// when an ID is reused by two platforms. Repeat the sync when due.
	brand := owner.must(200, "GET", base+"/brands", nil)["data"].([]any)[0].(map[string]any)["id"].(string)
	if n, err := e.srv.QueueDueSocialSyncs(ctx); err != nil || n != 1 {
		t.Fatalf("first social sync: %d queued, %v", n, err)
	}
	if n := owner.must(202, "POST", base+"/social/accounts/sync", nil)["connections"]; n != 1.0 {
		t.Fatalf("manual social sync queued %v connections", n)
	}
	social := func() string {
		t.Helper()
		if err := e.srv.SyncSocialAccounts(ctx, ws, id); err != nil {
			t.Fatal(err)
		}
		list := owner.must(200, "GET", base+"/social/accounts", nil)["data"].([]any)
		if len(list) != 2 {
			t.Fatalf("social accounts: %v", list)
		}
		var linkedin string
		for _, entry := range list {
			row := entry.(map[string]any)
			if row["integration_id"] != id || row["brand_id"] != brand || row["followers"] != 42.0 {
				t.Fatalf("social account: %v", row)
			}
			if row["channel"] == "linkedin" {
				linkedin = row["id"].(string)
			}
		}
		var posts, days int
		if err := e.pool.QueryRow(ctx, `SELECT
			(SELECT count(DISTINCT channel) FROM social_posts WHERE workspace_id=$1 AND channel IN ('linkedin','youtube') AND likes=5),
			(SELECT count(*) FROM social_account_days WHERE workspace_id=$1 AND followers=42 AND day=(now() AT TIME ZONE 'UTC')::date)`, ws).Scan(&posts, &days); err != nil {
			t.Fatal(err)
		}
		if linkedin == "" || posts != 2 || days != 2 {
			t.Fatalf("social metrics: LinkedIn %q, %d channels with posts, %d account days", linkedin, posts, days)
		}
		return linkedin
	}
	first := social()
	if _, err := e.pool.Exec(ctx, `UPDATE social_accounts SET followers=0, next_sync_at=now() WHERE workspace_id=$1 AND integration_id=$2`, ws, id); err != nil {
		t.Fatal(err)
	}
	if next := social(); next != first {
		t.Fatalf("second sync changed account identity from %s to %s", first, next)
	}

	// An empty full snapshot must not end discovery forever, or resume accounts
	// the owner deliberately paused. Move the previous job to yesterday's
	// idempotency bucket to emulate the next scheduled pass without a wall clock.
	owner.must(200, "PATCH", base+"/social/accounts/"+first, map[string]any{"status": "paused"})
	owner.must(200, "PATCH", base+"/integrations/"+id, map[string]any{"credentials": map[string]string{"api_key": "test_empty_social_snapshot"}})
	if err := e.srv.SyncSocialAccounts(ctx, ws, id); err != nil {
		t.Fatal(err)
	}
	var key string
	if err := e.pool.QueryRow(ctx, `SELECT idempotency_key FROM jobs WHERE workspace_id=$1 AND kind='social.sync' AND idempotency_key ~ ':[0-9]+$' LIMIT 1`, ws).Scan(&key); err != nil {
		t.Fatal(err)
	}
	if _, err := e.pool.Exec(ctx, `UPDATE jobs SET idempotency_key=idempotency_key||':prior' WHERE workspace_id=$1 AND idempotency_key=$2`, ws, key); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if n, err := e.srv.QueueDueSocialSyncs(ctx); err != nil || n != 1 {
			t.Fatalf("rediscovery candidates: %d %v", n, err)
		}
	}
	var once int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE workspace_id=$1 AND idempotency_key=$2`, ws, key).Scan(&once); err != nil || once != 1 {
		t.Fatal("not exactly one rediscovery in this bucket")
	}
	owner.must(200, "PATCH", base+"/integrations/"+id, map[string]any{"credentials": map[string]string{"api_key": "test_not_a_real_business_key"}})
	if err := e.srv.SyncSocialAccounts(ctx, ws, id); err != nil {
		t.Fatal(err)
	}
	var paused, active int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FILTER(WHERE status='paused'),count(*) FILTER(WHERE status='active') FROM social_accounts WHERE workspace_id=$1 AND integration_id=$2`, ws, id).Scan(&paused, &active); err != nil || paused != 1 || active != 1 {
		t.Fatalf("restored accounts: %d paused %d active %v", paused, active, err)
	}
	owner.must(200, "PATCH", base+"/social/accounts/"+first, map[string]any{"status": "active"})

	// A real sync pushes the first suppression. The next one remains local
	// after the admin turns pushing off for this connection.
	syncs := base + "/suppression-syncs"
	config := owner.must(200, "GET", syncs, nil)["data"].([]any)
	if len(config) != 1 {
		t.Fatalf("suppression connections: %v", config)
	}
	if c := config[0].(map[string]any); c["integration_id"] != id || c["push"] != true || c["can_pull"] != true {
		t.Fatalf("suppression settings: %v", c)
	}
	suppression := func(email string, want int) {
		t.Helper()
		owner.must(200, "POST", base+"/suppressions", map[string]any{"values": []string{email}})
		if res, err := e.platforms.Sync(ctx, ws, id); err != nil || res.OptOutsPushed != want {
			t.Fatalf("suppression sync: %+v, %v", res, err)
		}
	}
	suppression("first@acme.example", 1)
	owner.must(200, "PATCH", syncs+"/"+id, map[string]bool{"push": false})
	suppression("second@acme.example", 0)

	// The same workspace-bound eligibility rule governs discovery and selection.
	visSettings := base + "/visitors/settings"
	companies := owner.must(200, "GET", visSettings, nil)["reveal_connections"].([]any)
	if len(companies) != 1 || companies[0].(map[string]any)["id"] != id {
		t.Fatalf("company resolver: %v", companies)
	}
	owner.must(200, "PUT", visSettings, map[string]any{"reveal_integration_id": id, "reveal_companies": true})
	owner.must(400, "PUT", otherBase+"/visitors/settings", map[string]any{"reveal_integration_id": id})
	botLogs := func(path string) []any {
		return owner.must(200, "GET", path+"/ai-bot-hits", nil)["connections"].([]any)
	}
	if rows := botLogs(base); len(rows) != 1 || rows[0].(map[string]any)["integration_id"] != id || len(botLogs(otherBase)) != 0 {
		t.Fatalf("bot log connections: %v", rows)
	}
	pre := owner.must(200, "GET", visSettings, nil)["people_connections"].([]any)
	offHook := strings.TrimPrefix(pre[0].(map[string]any)["webhook_url"].(string), "http://localhost:8080")
	// An empty envelope is not this fixture's person-list format. While off,
	// it is acknowledged without invoking that parser at all.
	if r := owner.must(200, "POST", offHook, map[string]string{}); r["ignored"] != "off" || r["received"] != 0.0 {
		t.Fatalf("before consent: %v", r)
	}

	settings := owner.must(200, "PUT", base+"/visitors/settings", map[string]any{"reveal_people": true, "accept_people_notice": true})
	connections := settings["people_connections"].([]any)
	if len(connections) != 1 || connections[0].(map[string]any)["id"] != id {
		t.Fatalf("visitor settings: %v", connections)
	}
	hook := strings.TrimPrefix(connections[0].(map[string]any)["webhook_url"].(string), "http://localhost:8080")
	visitor := []map[string]string{{"Email": "visitor@acme.example", "Name": "Example visitor"}}
	if res := owner.must(200, "POST", hook, visitor); res["added"] != 1.0 {
		t.Fatalf("visitor hook: %v", res)
	}
	var held bool
	if err := e.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM records WHERE workspace_id=$1 AND acquired_via=$2 AND needs_review)`, ws, plugin).Scan(&held); err != nil || !held {
		t.Fatalf("visitor held for review: %t, %v", held, err)
	}

	providers := func(path string) map[string]any {
		for _, v := range owner.must(200, "GET", path+"/data-providers", nil)["data"].([]any) {
			if p := v.(map[string]any); p["connector"] == plugin {
				return p
			}
		}
		return nil
	}
	if p := providers(base); p == nil || !slices.Equal(p["filters"].([]any), []any{"titles"}) ||
		p["integrations"].([]any)[0].(map[string]any)["id"] != id {
		t.Fatalf("search settings: %v", p)
	}
	preview := base + "/lead-lists/preview"
	owner.must(400, "POST", preview, map[string]any{"search_integration_id": id, "filters": map[string]any{"seniorities": []string{"manager"}}})
	run := owner.must(202, "POST", preview, map[string]any{"search_integration_id": id, "filters": map[string]any{"titles": []string{"designer"}}})
	if err := search.RunPending(ctx, ws); err != nil {
		t.Fatal(err)
	}
	run = owner.must(200, "GET", base+"/list-runs/"+run["id"].(string), nil)
	if run["status"] != "done" || run["total_matches"] != 1.0 {
		t.Fatalf("search execution: %v", run)
	}

	aiSettings := "/ai-visibility/settings"
	model := map[string]any{"models": []map[string]any{{"integration_id": id, "surface": "screen", "model": "chatgpt"}}}
	screens := owner.must(200, "PUT", base+aiSettings, model)["screens"].([]any)
	if len(screens) != 1 || screens[0].(map[string]any)["integration_id"] != id || screens[0].(map[string]any)["model"] != "chatgpt" {
		t.Fatalf("AI screen settings: %v", screens)
	}
	ask := func(ws string) (connectors.AnswerResult, error) {
		return e.srv.AIVisibilityScreens().Ask(ctx, ws, aivis.Target{IntegrationID: id, Model: "chatgpt"}, connectors.AnswerQuery{Prompt: "Example question"}, "")
	}
	if res, err := ask(ws); err != nil || res.Text != "Example answer" {
		t.Fatalf("screen execution: %v, %v", res, err)
	}
	if providers(otherBase) != nil || len(owner.must(200, "GET", otherBase+aiSettings, nil)["screens"].([]any)) != 0 ||
		len(owner.must(200, "GET", otherBase+"/visitors/settings", nil)["people_connections"].([]any)) != 0 ||
		len(owner.must(200, "GET", otherBase+"/suppression-syncs", nil)["data"].([]any)) != 0 {
		t.Fatal("plugin was offered in another workspace")
	}
	owner.must(404, "PATCH", otherBase+"/suppression-syncs/"+id, map[string]bool{"push": false})
	if _, err := ask(other); err == nil {
		t.Fatal("answer reader executed in another workspace")
	}

	owner.must(200, "PATCH", base+"/plugins/"+plugin, map[string]any{"generation": 1, "status": "disabled"})
	owner.must(400, "PUT", visSettings, map[string]any{"reveal_integration_id": id})
	if c := owner.must(200, "GET", visSettings, nil)["reveal_connections"].([]any); len(c) != 0 || len(botLogs(base)) != 0 {
		t.Fatalf("disabled company / logs listed: %v", c)
	}
	owner.must(404, "POST", hook, visitor)
	owner.must(404, "PATCH", syncs+"/"+id, map[string]bool{"push": true})
	owner.must(409, "POST", base+"/social/accounts/sync", nil)
	owner.must(400, "PUT", base+aiSettings, model)
	if providers(base) != nil || len(owner.must(200, "GET", base+aiSettings, nil)["screens"].([]any)) != 0 {
		t.Fatal("a paused plugin was offered for search or answers")
	}
	if _, err := e.platforms.Sync(ctx, ws, id); !errors.Is(err, connectors.ErrPluginPaused) {
		t.Fatalf("paused platform sync: %v", err)
	}
	if _, err := e.pool.Exec(ctx, `UPDATE social_accounts SET next_sync_at=now() WHERE workspace_id=$1`, ws); err != nil {
		t.Fatal(err)
	}
	if n, err := e.srv.QueueDueSocialSyncs(ctx); err != nil || n != 0 {
		t.Fatalf("paused social sync: %d queued, %v", n, err)
	}
	owner.must(200, "PATCH", base+"/plugins/"+plugin, map[string]any{"generation": 2, "status": "enabled"})
	second := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": plugin, "name": "Other lookup source", "credentials": map[string]string{"api_key": "test_not_real_other"}})["id"].(string)
	// Another brand deliberately uses automatic selection.
	auto := owner.must(201, "POST", base+"/brands", map[string]any{"name": "Auto brand", "website": "auto.example"})["id"].(string)
	// The original connection was automatically owned by sole brand A.
	// Explicitly make it split before exercising per-account assignments.
	split := owner.must(200, "PATCH", base+"/integrations/"+id, map[string]any{"brand_id": nil, "brand_kind": "split"})
	if split["brand_kind"] != "split" || split["brand_id"] != nil {
		t.Fatalf("fixture is not split: %v", split)
	}
	// Existing split assignments survive brand B entering the workspace.
	if _, err := e.pool.Exec(ctx, `UPDATE social_accounts SET next_sync_at=now() WHERE workspace_id=$1`, ws); err != nil {
		t.Fatal(err)
	}
	if err := e.srv.SyncSocialAccounts(ctx, ws, id); err != nil {
		t.Fatal(err)
	}
	// A new multi-brand owner is explicit; exercise first discovery on both
	// account channels (separate workspace-local profile IDs).
	owner.must(200, "PATCH", base+"/integrations/"+second, map[string]any{"brand_id": auto, "brand_kind": "brand"})
	// Both connections happen to report the same external IDs. No takeover.
	if err := e.srv.SyncSocialAccounts(ctx, ws, second); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM social_accounts WHERE workspace_id=$1 AND integration_id=$2`, ws, second).Scan(&n); err != nil || n != 0 {
		t.Fatalf("foreign historical account reused: %d, %v", n, err)
	}
	// With no prior owner, a split connection must defer rather than error or
	// assign arbitrarily; a brand-owned one then writes accounts and posts to B.
	if _, err := e.pool.Exec(ctx, `DELETE FROM social_accounts WHERE workspace_id=$1 AND integration_id=$2`, ws, id); err != nil {
		t.Fatal(err)
	}
	if err := e.srv.SyncSocialAccounts(ctx, ws, id); err != nil {
		t.Fatal(err)
	}
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM social_accounts WHERE workspace_id=$1`, ws).Scan(&n); err != nil || n != 0 {
		t.Fatalf("ambiguous accounts assigned: %d %v", n, err)
	}
	if err := e.srv.SyncSocialAccounts(ctx, ws, second); err != nil {
		t.Fatal(err)
	}
	var posts int
	if err := e.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM social_accounts WHERE workspace_id=$1 AND integration_id=$2 AND brand_id=$3),(SELECT count(*) FROM social_posts WHERE workspace_id=$1 AND brand_id=$3)`, ws, second, auto).Scan(&n, &posts); err != nil || n != 2 || posts != 2 {
		t.Fatalf("brand B metrics: accounts=%d, posts=%d, error=%v", n, posts, err)
	}
	autoSettings := "/v1/brands/" + auto + "/visitors/settings"
	owner.must(200, "PUT", autoSettings, map[string]any{"reveal_companies": true, "reveal_integration_id": nil})
	owner.must(204, "DELETE", base+"/integrations/"+second, nil)
	if s := owner.must(200, "GET", visSettings, nil); s["reveal_companies"] != true || s["reveal_integration_id"] != id {
		t.Fatalf("unrelated deletion changed selection: %v", s)
	}
	owner.must(204, "DELETE", base+"/integrations/"+id, nil)
	if s := owner.must(200, "GET", visSettings, nil); s["reveal_companies"] != false || s["reveal_integration_id"] != nil {
		t.Fatalf("deleted selected connection did not pause: %v", s)
	}
	if s := owner.must(200, "GET", autoSettings, nil); s["reveal_companies"] != true || s["reveal_integration_id"] != nil {
		t.Fatalf("explicit automatic selection changed: %v", s)
	}

}

func TestConnectorPluginVisitorBrandScope(t *testing.T) {
	ctx := t.Context()
	rt, err := plugins.NewRuntime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close(context.Background()) })
	e := freshEnvWith(t, func(opts *api.Options) {
		opts.Integrations.Plugins = &plugins.Store{Pool: opts.Integrations.Pool, Runtime: rt}
	})
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	brand := owner.must(200, "GET", base+"/brands", nil)["data"].([]any)[0].(map[string]any)["id"].(string)
	u := base64.StdEncoding.EncodeToString(testPlugin(t, "engine/internal/api/testdata/businessplugin", "1.0.0"))
	d := owner.must(201, "POST", base+"/plugins/packages", map[string]string{"upload": u})["digest"]
	plug := owner.must(201, "POST", base+"/plugins", map[string]any{"digest": d})["connector"]
	id := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": plug, "credentials": map[string]string{"api_key": "test_not_real_scope_key"}})["id"].(string)
	key := owner.must(201, "POST", "/v1/brands/"+brand+"/site-keys", map[string]any{"name": "Fixture", "origins": []string{"https://acme.example"}})["key"].(string)
	vis := "/v1/brands/" + brand + "/visitors/settings"
	s := owner.must(200, "PUT", vis, map[string]any{"reveal_companies": true, "reveal_integration_id": id, "reveal_people": true, "accept_people_notice": true})
	hook := strings.TrimPrefix(s["people_connections"].([]any)[0].(map[string]any)["webhook_url"].(string), "http://localhost:8080")
	visit := func(anon string) {
		t.Helper()
		b, _ := json.Marshal(map[string]any{"key": key, "consent": true, "batch": []any{map[string]any{"type": "page", "anonymousId": anon, "context": map[string]any{"page": map[string]any{"path": "/pricing", "url": "https://acme.example/pricing"}}}}})
		req := httptest.NewRequest("POST", "/v1/site/events", strings.NewReader(string(b)))
		req.Header.Set("Origin", "https://acme.example")
		req.Header.Set("Content-Type", "text/plain;charset=UTF-8")
		req.Header.Set("User-Agent", "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_0) AppleWebKit/605.1.15 Safari/605.1.15")
		req.RemoteAddr = "192.0.2.21:4321"
		rec := httptest.NewRecorder()
		e.h.ServeHTTP(rec, req)
		if rec.Code != 200 {
			t.Fatalf("visit: %d %s", rec.Code, rec.Body)
		}
	}
	visit("first-brand-consenting")
	var queued int64
	if err := e.pool.QueryRow(ctx, `SELECT id FROM jobs WHERE workspace_id=$1 AND kind='visitor_reveal' AND payload->>'brand_id'=$2 AND payload->>'integration_id'=$3`, ws, brand, id).Scan(&queued); err != nil {
		t.Fatal(err)
	}
	// Brand B's default (off) must never inherit A's opt-in. The job was
	// legitimate when queued but its original single-brand scope no longer is.
	second := owner.must(201, "POST", base+"/brands", map[string]any{"name": "Separate site", "website": "separate.example"})["id"].(string)
	for _, bid := range []string{brand, second} {
		p := "/v1/brands/" + bid + "/visitors/settings"
		v := owner.must(200, "GET", p, nil)
		if len(v["reveal_connections"].([]any)) != 0 || len(v["people_connections"].([]any)) != 0 {
			t.Fatal("ambiguous plugin offered")
		}
		owner.must(400, "PUT", p, map[string]string{"reveal_integration_id": id})
	}
	owner.must(404, "POST", hook, []map[string]string{{"Email": "fixture@acme.example"}})
	visit("after-second-brand")
	var n int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE workspace_id=$1 AND kind='visitor_reveal'`, ws).Scan(&n); err != nil || n != 1 {
		t.Fatalf("new ambiguous visitor job: %d %v", n, err)
	}
	if _, err := e.pool.Exec(ctx, `UPDATE jobs SET run_at=now() WHERE id=$1`, queued); err != nil {
		t.Fatal(err)
	}
	e.runCRMImports(t)
	deadline := time.Now().Add(12 * time.Second)
	for {
		var status string
		if err := e.pool.QueryRow(ctx, `SELECT status FROM jobs WHERE id=$1`, queued).Scan(&status); err != nil {
			t.Fatal(err)
		}
		if status == "succeeded" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("stale job: %v", status)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM visitor_ip_lookups WHERE workspace_id=$1`, ws).Scan(&n); err != nil || n != 0 {
		t.Fatalf("stale result persisted: %d %v", n, err)
	}
}

func TestConnectorPluginVisitorProviderBinding(t *testing.T) {
	ctx := t.Context()
	rt, err := plugins.NewRuntime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close(context.Background()) })
	e := freshEnvWith(t, func(opts *api.Options) {
		opts.Integrations.Plugins = &plugins.Store{Pool: opts.Integrations.Pool, Runtime: rt}
	})
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	brand := owner.must(200, "GET", base+"/brands", nil)["data"].([]any)[0].(map[string]any)["id"].(string)
	u := base64.StdEncoding.EncodeToString(testPlugin(t, "engine/internal/api/testdata/businessplugin", "1.0.0"))
	d := owner.must(201, "POST", base+"/plugins/packages", map[string]string{"upload": u})["digest"]
	plug := owner.must(201, "POST", base+"/plugins", map[string]any{"digest": d})["connector"]
	id := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": plug, "credentials": map[string]string{"api_key": "test_not_real_scope_key"}})["id"].(string)
	key := owner.must(201, "POST", "/v1/brands/"+brand+"/site-keys", map[string]any{"name": "Fixture", "origins": []string{"https://acme.example"}})["key"].(string)
	vis := "/v1/brands/" + brand + "/visitors/settings"
	owner.must(200, "PUT", vis, map[string]any{"reveal_companies": true, "reveal_integration_id": id, "reveal_people": true, "accept_people_notice": true})
	visit := func(anon string) {
		t.Helper()
		b, _ := json.Marshal(map[string]any{"key": key, "consent": true, "batch": []any{map[string]any{"type": "page", "anonymousId": anon, "context": map[string]any{"page": map[string]any{"path": "/pricing", "url": "https://acme.example/pricing"}}}}})
		req := httptest.NewRequest("POST", "/v1/site/events", strings.NewReader(string(b)))
		req.Header.Set("Origin", "https://acme.example")
		req.Header.Set("Content-Type", "text/plain;charset=UTF-8")
		req.Header.Set("User-Agent", "Mozilla/5.0 (Macintosh; Intel Mac OS X 14_0) AppleWebKit/605.1.15 Safari/605.1.15")
		req.RemoteAddr = "192.0.2.21:4321"
		rec := httptest.NewRecorder()
		e.h.ServeHTTP(rec, req)
		if rec.Code != 200 {
			t.Fatalf("visit: %d %s", rec.Code, rec.Body)
		}
	}

	// Queue A's lookup, save its first result, and leave another A lookup pending.
	gen := func() int64 {
		var v int64
		if err := e.pool.QueryRow(ctx, `SELECT provider_generation FROM integrations WHERE workspace_id=$1 AND id=$2`, ws, id).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	count := func(sql string) int {
		var n int
		if err := e.pool.QueryRow(ctx, sql, ws).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	lookupCount := func() int { return count(`SELECT count(*) FROM visitor_ip_lookups WHERE workspace_id=$1`) }
	jobsCount := func() int { return count(`SELECT count(*) FROM jobs WHERE workspace_id=$1 AND kind='visitor_reveal'`) }
	rotate := func(key string) {
		owner.must(200, "PATCH", base+"/integrations/"+id, map[string]any{"credentials": map[string]string{"api_key": key}})
	}
	run := func(anon string) {
		var jid int64
		if err := e.pool.QueryRow(ctx, `UPDATE jobs SET run_at=now() WHERE workspace_id=$1 AND kind='visitor_reveal' AND payload->>'anonymous_id'=$2 AND status='queued' RETURNING id`, ws, anon).Scan(&jid); err != nil {
			t.Fatal(err)
		}
		q := jobs.New(e.pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
		q.Only = []string{"visitor_reveal"}
		q.PollInterval = 20 * time.Millisecond
		e.srv.RegisterJobs(q)
		child, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); _ = q.Run(child, 1) }()
		defer func() { cancel(); <-done }()
		until := time.Now().Add(20 * time.Second)
		for {
			var status string
			var why *string
			if err := e.pool.QueryRow(ctx, `SELECT status,last_error FROM jobs WHERE id=$1`, jid).Scan(&status, &why); err != nil {
				t.Fatal(err)
			}
			if status == "succeeded" {
				return
			}
			if time.Now().After(until) {
				t.Fatalf("provider job status=%s error=%v", status, why)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}
	a := gen()
	old, err := e.integrations.Get(ctx, e.pool, ws, id)
	if err != nil {
		t.Fatal(err)
	}
	visit("pending-a")
	// Hold one pending job independently from a successful lookup for the same IP.
	if _, err := e.pool.Exec(ctx, `UPDATE jobs SET run_at=now()+interval '2 days' WHERE workspace_id=$1 AND kind='visitor_reveal'`, ws); err != nil {
		t.Fatal(err)
	}
	visit("completed-a")
	run("completed-a")
	if lookupCount() != 1 {
		t.Fatal("A result missing")
	}
	rotate("test_rotated_same_provider")
	if gen() != a {
		t.Fatal("same-provider key rotation invalidated the binding")
	}
	visit("cached-a")
	if jobsCount() != 2 {
		t.Fatal("same-account result was not reused")
	}
	rotate("test_replacement_account")
	if gen() == a {
		t.Fatal("provider replacement retained generation")
	}
	if err := e.integrations.CheckedOpened(ctx, old, &old.Account, nil); err != nil {
		t.Fatal(err)
	}
	now, err := e.integrations.Get(ctx, e.pool, ws, id)
	if err != nil || now.Account.ID != "replacement-account" {
		t.Fatalf("stale retest replaced current account: %v %v", now.Account.ID, err)
	}
	run("pending-a")
	if lookupCount() != 1 {
		t.Fatal("stale A job looked up using B")
	}
	visit("fresh-b")
	if jobsCount() != 3 {
		t.Fatal("A cache reused on B")
	}
	run("fresh-b")
	if lookupCount() != 2 {
		t.Fatal("B did not get an independent result")
	}
	rotate("test_blank_account_one")
	anonGen := gen()
	rotate("test_blank_account_two")
	if anonGen == gen() {
		t.Fatal("a credential replacement without stable provider identity must revoke the generation")
	}
}
