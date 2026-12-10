package api_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/outflareai/outflare/engine/internal/adconv"
	"github.com/outflareai/outflare/engine/internal/adsync"
	"github.com/outflareai/outflare/engine/internal/api"
	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/connectors/plugins"
	"github.com/outflareai/outflare/engine/internal/inbound"
	"github.com/outflareai/outflare/engine/internal/jobs"
	"github.com/outflareai/outflare/engine/internal/journeys"
	"github.com/outflareai/outflare/engine/internal/llm"
	"github.com/outflareai/outflare/engine/internal/outcomes"
	"github.com/outflareai/outflare/engine/internal/track"
	"github.com/outflareai/outflare/sdk/connectorplugin"
)

func TestConnectorPluginLifecycle(t *testing.T) {
	ctx := context.Background()
	rt, err := plugins.NewRuntime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close(ctx) })
	e := freshEnvWith(t, func(opts *api.Options) {
		opts.Integrations.Plugins = &plugins.Store{Pool: opts.Integrations.Pool, Runtime: rt}
	})
	capture := track.Capture(t)
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	packagePath := base + "/plugins/packages"
	listing := owner.must(200, "GET", base+"/plugins/catalog", nil)
	if listing["refresh_available"] != false {
		t.Fatalf("unexpected remote catalog: %v", listing)
	}
	owner.must(409, "POST", base+"/plugins/catalog/refresh", nil)
	catalog := listing["data"].([]any)
	if len(catalog) < 2 {
		t.Fatalf("catalog: %v", catalog)
	}
	listed := catalog[0].(map[string]any)
	bundled := owner.must(201, "POST", packagePath, map[string]any{"catalog_digest": listed["digest"]})
	if bundled["trusted"] != true {
		t.Fatalf("unexpected catalog trust: %v", bundled)
	}
	owner.must(400, "POST", packagePath, map[string]string{"url": "https://127.0.0.1/plugin.zip"})
	queued := owner.must(202, "POST", packagePath, map[string]string{"url": "https://acme.example/plugin.zip"})
	owner.must(200, "GET", base+"/plugins/downloads/"+queued["id"].(string), nil)

	b := testPlugin(t, "integrations/plugins/example", "1.0.0")
	staged := owner.must(201, "POST", packagePath, map[string]string{"upload": base64.StdEncoding.EncodeToString(b)})
	digest := staged["digest"].(string)
	owner.must(200, "GET", packagePath+"/"+digest, nil)
	other := owner.must(201, "POST", "/v1/workspaces", map[string]string{"name": "Other workspace"})["id"].(string)
	owner.must(404, "GET", "/v1/workspaces/"+other+"/plugins/packages/"+digest, nil)
	i := owner.must(201, "POST", base+"/plugins", map[string]string{"digest": digest})
	id := i["connector"].(string)
	p := base + "/plugins/" + id
	owner.must(200, "GET", p, nil)
	owner.must(200, "GET", base+"/plugins", nil)

	for _, q := range []struct {
		path string
		want bool
	}{{base + "/connectors", true}, {"/v1/connectors", false}} {
		listing := owner.must(200, "GET", q.path, nil)["data"].([]any)
		found := false
		for _, v := range listing {
			if v.(map[string]any)["id"] == id {
				found = true
			}
		}
		if found != q.want {
			t.Fatalf("unexpected catalog visibility on %s: %t", q.path, found)
		}
	}
	acct := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": id, "credentials": map[string]string{"api_key": "test_not_a_real_plugin_key"}})
	intID := acct["id"].(string)
	if acct["connector_name"] != "Example verifier" || acct["brand_kind"] != connectors.KindShared || acct["brand_id"] != nil {
		t.Fatalf("connection view: %v", acct)
	}
	if saved := owner.must(200, "GET", base+"/integrations/"+intID, nil); saved["brand_kind"] != connectors.KindShared {
		t.Fatalf("stored connection kind: %v", saved["brand_kind"])
	}
	o, err := e.integrations.Open(ctx, e.pool, ws, intID)
	if err != nil {
		t.Fatal(err)
	}
	v, ok := connectors.As[connectors.Verifier](o.Connector)
	if !ok {
		t.Fatal("plugin has no verifier adapter")
	}
	answer, err := v.Verify(ctx, o.Client, o.Creds, "ana@acme.example")
	if err != nil || answer.Reason != "example fixture" {
		t.Fatalf("verify: %v %v", answer, err)
	}

	var brand string
	if err := e.pool.QueryRow(ctx, `SELECT id FROM brands WHERE workspace_id=$1 ORDER BY created_at LIMIT 1`, ws).Scan(&brand); err != nil {
		t.Fatal(err)
	}
	brandPath := "/v1/brands/" + brand
	// An account allocation can change between queuing and executing a run.
	otherConnection := owner.must(201, "POST", base+"/integrations", map[string]any{
		"connector": id, "name": "Allocated accounts", "credentials": map[string]string{"api_key": "test_not_a_real_plugin_key"},
	})
	otherID := otherConnection["id"].(string)
	request := map[string]any{"integration_id": otherID, "operation": "status", "input": map[string]any{}}
	// A queued read, including a historical unbound row, must never be
	// attributed to a subsequent verified account on the same integration.
	oldOwner := owner.must(202, "POST", brandPath+"/plugin-runs", map[string]any{"integration_id": intID, "operation": "status", "input": map[string]any{}})
	historical := owner.must(202, "POST", brandPath+"/plugin-runs", map[string]any{"integration_id": intID, "operation": "status", "input": map[string]any{}})
	if _, err := e.pool.Exec(ctx, `UPDATE connector_plugin_runs SET provider_generation=NULL WHERE id=$1`, historical["id"]); err != nil {
		t.Fatal(err)
	}
	if err := e.integrations.Checked(ctx, e.pool, ws, intID, &connectors.Account{ID: "different-fixture-provider"}, nil); err != nil {
		t.Fatal(err)
	}
	queuedBeforeSplit := owner.must(202, "POST", brandPath+"/plugin-runs", request)
	owner.must(200, "PATCH", base+"/integrations/"+otherID, map[string]string{"brand_kind": connectors.KindSplit})
	if ops := owner.must(200, "GET", brandPath+"/integrations/"+otherID+"/operations", nil)["data"].([]any); len(ops) != 0 {
		t.Fatal("split connection advertised custom operations")
	}
	refused := owner.must(409, "POST", brandPath+"/plugin-runs", request)
	if refused["error"].(map[string]any)["code"] != "not_available" {
		t.Fatalf("split connection refusal: %v", refused)
	}
	owner.must(200, "GET", brandPath+"/integrations/"+intID+"/operations", nil)
	run := owner.must(202, "POST", brandPath+"/plugin-runs", map[string]any{"integration_id": intID, "operation": "status", "input": map[string]any{}})
	runPath := brandPath + "/plugin-runs/" + run["id"].(string)
	owner.must(200, "PATCH", p, map[string]any{"generation": 1, "status": "disabled"})
	owner.must(409, "PATCH", p, map[string]any{"generation": 1, "status": "enabled"})
	if _, err := v.Verify(ctx, o.Client, o.Creds, "ana@acme.example"); err == nil {
		t.Fatal("an already opened connection ignored disable")
	}
	q := jobs.New(e.pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
	q.Only = []string{"connector_plugin.run"}
	e.srv.RegisterJobs(q)
	worker, cancel := context.WithCancel(ctx)
	defer cancel()
	go q.Run(worker, 1)
	deadline := time.Now().Add(8 * time.Second)
	for {
		var paused bool
		var tries int
		if err := e.pool.QueryRow(ctx, `SELECT paused_connector IS NOT NULL, attempts FROM jobs WHERE workspace_id=$1 AND idempotency_key=$2`, ws, run["id"]).Scan(&paused, &tries); err != nil {
			t.Fatal(err)
		}
		if paused {
			if tries != 0 {
				t.Fatalf("paused job used an attempt: %d", tries)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("plugin job did not pause")
		}
		time.Sleep(25 * time.Millisecond)
	}
	owner.must(200, "PATCH", p, map[string]any{"generation": 2, "status": "enabled"})
	deadline = time.Now().Add(8 * time.Second)
	for {
		result := owner.must(200, "GET", runPath, nil)
		if result["status"] == "succeeded" {
			if result["result"].(map[string]any)["ready"] != true {
				t.Fatalf("unexpected result: %v", result)
			}
			break
		}
		if result["status"] == "failed" || time.Now().After(deadline) {
			t.Fatalf("run: %v", result)
		}
		time.Sleep(100 * time.Millisecond)
	}
	owner.must(200, "GET", brandPath+"/plugin-runs", nil)
	for _, prior := range []map[string]any{oldOwner, historical} {
		v := owner.must(200, "GET", brandPath+"/plugin-runs/"+prior["id"].(string), nil)
		if v["status"] != "failed" || v["result"] != nil || v["error_code"] != "provider_account_changed" {
			t.Fatalf("read followed a new account: %v", v)
		}
	}
	blocked := owner.must(200, "GET", brandPath+"/plugin-runs/"+queuedBeforeSplit["id"].(string), nil)
	if blocked["status"] != "failed" || blocked["error_code"] != "not_available" || blocked["result"] != nil {
		t.Fatalf("run queued before allocation changed: %v", blocked)
	}
	owner.must(200, "DELETE", p+"?generation=3", nil)
	owner.must(200, "GET", base+"/integrations/"+intID, nil)
	owner.must(200, "PATCH", p, map[string]any{"generation": 4, "status": "enabled"})
	if _, err := e.integrations.Open(ctx, e.pool, ws, intID); err != nil {
		t.Fatalf("recovered connection: %v", err)
	}
	upgrade := owner.must(201, "POST", packagePath, map[string]string{"upload": base64.StdEncoding.EncodeToString(testPlugin(t, "integrations/plugins/example", "1.0.1"))})
	next := owner.must(200, "PATCH", p, map[string]any{"generation": 5, "status": "enabled", "digest": upgrade["digest"]})
	if next["version"] != "1.0.1" {
		t.Fatalf("upgrade: %v", next)
	}
	rollback := owner.must(200, "PATCH", p, map[string]any{"generation": 6, "status": "enabled", "digest": digest})
	if rollback["version"] != "1.0.0" {
		t.Fatalf("rollback: %v", rollback)
	}

	if !slices.ContainsFunc(capture(), func(e track.Event) bool { return e.Name == "connector_plugin.installed" }) {
		t.Fatal("plugin installation event was not captured")
	}
}

func TestConnectorPluginHookCleanup(t *testing.T) {
	ctx := t.Context()
	rt, err := plugins.NewRuntime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close(context.Background()) })
	var live *inbound.Service
	e := freshEnvWith(t, func(opts *api.Options) {
		opts.Integrations.Plugins = &plugins.Store{Pool: opts.Integrations.Pool, Runtime: rt}
		live = &inbound.Service{Pool: opts.Integrations.Pool, Store: opts.Integrations, Box: opts.Box, PublicURL: "https://hooks.example"}
		opts.Inbound = live
	})
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	b := testPlugin(t, "engine/internal/api/testdata/hookplugin", "1.0.0")
	p := owner.must(201, "POST", base+"/plugins/packages", map[string]string{"upload": base64.StdEncoding.EncodeToString(b)})
	plugin := owner.must(201, "POST", base+"/plugins", map[string]any{"digest": p["digest"]})["connector"].(string)
	pluginPath := base + "/plugins/" + plugin
	account := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": plugin, "credentials": map[string]string{"api_key": "test_cleanup_unavailable"}})
	id := account["id"].(string)
	hookPath := base + "/integrations/" + id + "/hook"
	view := owner.must(200, "POST", hookPath, nil)
	oldURL := view["url"].(string)
	startWorker := func(kind string) func() {
		q := jobs.New(e.pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
		q.Only = []string{kind}
		q.PollInterval = 25 * time.Millisecond
		live.Register(q)
		e.srv.RegisterJobs(q)
		worker, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); _ = q.Run(worker, 1) }()
		stop := func() { cancel(); <-done }
		t.Cleanup(stop)
		return stop
	}
	stopRegister := startWorker(inbound.JobRegister)
	waitFor(t, owner, hookPath, func(view map[string]any) bool { return view["status"] == "waiting" })
	owner.must(200, "DELETE", pluginPath+"?generation=1", nil)
	owner.must(200, "PATCH", pluginPath, map[string]any{"generation": 2, "status": "enabled"})
	owner.must(409, "POST", hookPath, nil)
	if v := owner.must(200, "GET", hookPath, nil); v["status"] != "off" || v["url"] != nil {
		t.Fatalf("retiring webhook was available: %v", v)
	}
	owner.must(404, "POST", strings.TrimPrefix(oldURL, "https://hooks.example"), map[string]string{})
	stopCleanup := startWorker("connector_plugin.cleanup_hooks")
	waitForCleanup := func(query string) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for {
			var ok bool
			if err := e.pool.QueryRow(ctx, query, ws, id).Scan(&ok); err != nil {
				t.Fatal(err)
			}
			if ok {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for webhook cleanup: " + query)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	waitForCleanup(`SELECT EXISTS(SELECT 1 FROM connection_hooks h JOIN jobs j ON j.id=h.cleanup_job_id
		WHERE h.workspace_id=$1 AND h.integration_id=$2 AND h.remote_ids=ARRAY['example-subscription'] AND j.last_error IS NOT NULL)`)
	if err := e.integrations.UpdateCreds(ctx, e.pool, ws, id, connectors.Creds{"api_key": "test_cleanup_ready"}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.pool.Exec(ctx, `UPDATE jobs j SET run_at=now() FROM connection_hooks h WHERE h.workspace_id=$1 AND h.integration_id=$2 AND j.id=h.cleanup_job_id`, ws, id); err != nil {
		t.Fatal(err)
	}
	waitForCleanup(`SELECT EXISTS(SELECT 1 FROM audit_events WHERE workspace_id=$1 AND target_id=$2 AND action='connector_plugin.hooks_removed')`)
	if v := owner.must(200, "POST", hookPath, nil); v["url"] == nil || v["url"] == oldURL {
		t.Fatalf("new hook: %v", v)
	}
	waitFor(t, owner, hookPath, func(view map[string]any) bool { return view["status"] == "waiting" })
	stopCleanup()
	v2 := owner.must(201, "POST", base+"/plugins/packages", map[string]string{"upload": base64.StdEncoding.EncodeToString(testPlugin(t, "engine/internal/api/testdata/hookplugin", "1.0.1"))})
	owner.must(200, "PATCH", pluginPath, map[string]any{"generation": 3, "status": "enabled", "digest": v2["digest"]})
	stopRegister()
	if v := owner.must(200, "POST", hookPath+"/rotate", nil); v["status"] != "setting_up" {
		t.Fatalf("rotate did not queue registration: %v", v)
	}
	// The existing registration belongs to the original account; reinstalling
	// or deleting after changing the key to another account may not repurpose it.
	owner.must(200, "PATCH", base+"/integrations/"+id, map[string]any{"credentials": map[string]string{"api_key": "test_replacement_account"}})
	owner.must(200, "DELETE", pluginPath+"?generation=4", nil)
	waitForCleanup(`SELECT EXISTS(SELECT 1 FROM connection_hooks h JOIN jobs j ON j.id=h.cleanup_job_id
		JOIN connector_plugin_packages p ON p.workspace_id=h.workspace_id AND p.digest=j.payload->>'Digest'
		WHERE h.workspace_id=$1 AND h.integration_id=$2 AND p.metadata->>'version'='1.0.0')`)
	owner.must(204, "DELETE", base+"/integrations/"+id, nil)
	startWorker("connector_plugin.cleanup_hooks")
	waitForCleanup(`SELECT count(*)=2 FROM audit_events WHERE workspace_id=$1 AND target_id=$2 AND action='connector_plugin.hooks_removed'`)
	var retained bool
	if err := e.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM jobs WHERE workspace_id=$1
		AND kind='connector_plugin.cleanup_hooks' AND payload ? 'credentials')`, ws).Scan(&retained); err != nil || retained {
		t.Fatalf("completed hook cleanup still holds credentials: %t %v", retained, err)
	}
}

func TestConnectorPluginAdsSync(t *testing.T) {
	ctx := t.Context()
	rt, err := plugins.NewRuntime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close(context.Background()) })
	e := freshEnvWith(t, func(opts *api.Options) {
		opts.Integrations.Plugins = &plugins.Store{Pool: opts.Integrations.Pool, Runtime: rt}
		opts.AdSync.Now = func() time.Time { return time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC) }
	})
	owner, ws := setupOwner(t, e.h)
	other := owner.must(201, "POST", "/v1/workspaces", map[string]string{"name": "Other workspace"})["id"].(string)
	upload := base64.StdEncoding.EncodeToString(testPlugin(t, "engine/internal/api/testdata/adsplugin", "1.0.0"))
	connect := func(ws string) (base, plugin, id string) {
		base = "/v1/workspaces/" + ws
		p := owner.must(201, "POST", base+"/plugins/packages", map[string]string{"upload": upload})
		plugin = owner.must(201, "POST", base+"/plugins", map[string]any{"digest": p["digest"]})["connector"].(string)
		account := owner.must(201, "POST", base+"/integrations", map[string]any{
			"connector": plugin, "credentials": map[string]string{"api_key": "test_not_a_real_ad_key"},
		})
		return base, plugin, account["id"].(string)
	}
	base, plugin, id := connect(ws)
	otherBase, otherPlugin, _ := connect(other)
	owner.must(200, "PATCH", otherBase+"/plugins/"+otherPlugin, map[string]any{"generation": 1, "status": "disabled"})
	o, err := e.integrations.Open(ctx, e.pool, ws, id)
	if err != nil {
		t.Fatal(err)
	}
	creator, ok := connectors.As[connectors.AdCreator](o.Connector)
	if !ok {
		t.Fatal("plugin does not expose AdCreator")
	}
	for _, draft := range []connectors.AdDraft{
		{Kind: connectors.DraftAd, Name: "Example draft", AdGroupID: "example-ad-group"},
		{Kind: connectors.DraftAdGroup, Name: "Example draft", CampaignID: "example-campaign"},
	} {
		if err := creator.CheckDraft(draft); err != nil {
			t.Fatalf("checking %s did not receive the parent: %v", draft.Kind, err)
		}
		made, err := creator.CreateAds(ctx, o.Client, o.Creds, connectors.AdAccount{}, draft)
		if err != nil || made.AdGroupID != draft.AdGroupID || made.CampaignID != draft.CampaignID {
			t.Fatalf("creating %s did not receive the parent: %+v %v", draft.Kind, made, err)
		}
	}

	if err := e.ads.QueueDue(ctx); err != nil {
		t.Fatal(err)
	}
	q := jobs.New(e.pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
	q.Only = []string{adsync.JobSync, adsync.JobChangeEvents, adconv.JobAudience, adconv.JobMatchQuality}
	q.PollInterval = 25 * time.Millisecond
	e.ads.Register(q)
	now := time.Now().UTC()
	sender := &adconv.Sender{Pool: e.pool, Store: e.integrations, Log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now: func() time.Time { return now }}
	sender.Register(q)
	worker, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); _ = q.Run(worker, 1) }()
	t.Cleanup(func() { cancel(); <-done })

	connections := waitFor(t, owner, base+"/ads/connections", func(resp map[string]any) bool {
		list := resp["data"].([]any)
		return len(list) == 1 && list[0].(map[string]any)["last_ok_at"] != nil
	})["data"].([]any)
	if c := connections[0].(map[string]any); c["connector"] != plugin || c["accounts"] != float64(1) {
		t.Fatalf("scheduled sync result: %v", c)
	}
	if err := e.ads.QueueChangeEvents(ctx); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		var stored bool
		if err := e.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM ad_change_events WHERE workspace_id=$1 AND external_id='example-change' AND actor='')`, ws).Scan(&stored); err != nil {
			t.Fatal(err)
		}
		if stored {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("scheduled plugin ad change was not stored")
		}
		time.Sleep(25 * time.Millisecond)
	}

	queued := owner.must(202, "POST", base+"/ads/sync", nil)["queued"].([]any)
	if len(queued) != 1 || queued[0] != id {
		t.Fatalf("manual sync omitted the plugin: %v", queued)
	}
	if list := owner.must(200, "GET", otherBase+"/ads/connections", nil)["data"].([]any); len(list) != 0 {
		t.Fatalf("a disabled plugin in another workspace was offered for sync: %v", list)
	}
	var otherJobs int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE workspace_id=$1 AND kind IN ($2,$3)`, other, adsync.JobSync, adsync.JobChangeEvents).Scan(&otherJobs); err != nil || otherJobs != 0 {
		t.Fatalf("jobs for disabled plugin: %d, %v", otherJobs, err)
	}

	brand := owner.must(200, "GET", base+"/brands", nil)["data"].([]any)[0].(map[string]any)["id"].(string)
	brandBase := "/v1/brands/" + brand
	audiences := brandBase + "/ads/audiences"
	accounts := owner.must(200, "GET", audiences, nil)["accounts"].([]any)
	if len(accounts) != 1 || accounts[0].(map[string]any)["can_sync"] != true {
		t.Fatalf("audience accounts: %v", accounts)
	}
	account := accounts[0].(map[string]any)["id"].(string)
	var list string
	if err := e.pool.QueryRow(ctx, `INSERT INTO smart_lists (workspace_id, brand_id, name, kind)
		VALUES ($1, $2, 'Example customers', 'static') RETURNING id`, ws, brand).Scan(&list); err != nil {
		t.Fatal(err)
	}
	audience := owner.must(201, "POST", audiences, map[string]any{"name": "Example audience", "list_id": list, "ad_account_ids": []string{account}})
	waitFor(t, owner, audiences+"/"+audience["id"].(string), func(resp map[string]any) bool {
		d := resp["destinations"].([]any)[0].(map[string]any)
		return d["status"] == "synced" && d["external_id"] == "example-audience"
	})

	owner.must(201, "POST", base+"/ads/conversion-rules", map[string]any{
		"account_id": account, "event_name": "order_completed", "target_id": "example-pixel", "event_type": "Purchase",
	})
	if err := sender.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, owner, brandBase+"/ads/match-quality", func(resp map[string]any) bool {
		rows := resp["data"].([]any)
		return len(rows) == 1 && rows[0].(map[string]any)["score"] == 8.0
	})

	cancel()
	<-done
	owner.must(200, "PATCH", base+"/plugins/"+plugin, map[string]any{"generation": 1, "status": "disabled"})
	accounts = owner.must(200, "GET", audiences, nil)["accounts"].([]any)
	if len(accounts) != 1 || accounts[0].(map[string]any)["can_sync"] != false {
		t.Fatalf("paused audience accounts: %v", accounts)
	}
	owner.must(422, "POST", audiences, map[string]any{"name": "Another audience", "list_id": list, "ad_account_ids": []string{account}})
	if _, err := e.pool.Exec(ctx, `UPDATE ad_audience_destinations SET synced_at = now() - interval '1 day' WHERE workspace_id = $1`, ws); err != nil {
		t.Fatal(err)
	}
	countJobs := func(kind string) int {
		t.Helper()
		var n int
		if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE workspace_id=$1 AND kind=$2`, ws, kind).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	audienceJobs := countJobs(adconv.JobAudience)
	now = now.AddDate(0, 0, 1)
	if err := sender.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if n := countJobs(adconv.JobMatchQuality); n != 1 {
		t.Fatalf("daily match quality jobs after pause: %d", n)
	}
	if n := countJobs(adconv.JobAudience); n != audienceJobs {
		t.Fatalf("daily audience jobs after pause: %d (was %d)", n, audienceJobs)
	}
}

func TestConnectorPluginBudgetAndMedia(t *testing.T) {
	ctx := t.Context()
	rt, err := plugins.NewRuntime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rt.Close(context.Background()) })
	var crm *outcomes.Syncer
	e := freshEnvWith(t, func(opts *api.Options) {
		opts.Files = &memBlobs{m: map[string][]byte{}}
		opts.Integrations.Plugins = &plugins.Store{Pool: opts.Integrations.Pool, Runtime: rt}
		crm = &outcomes.Syncer{Pool: opts.Integrations.Pool, Store: opts.Integrations, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
		opts.Outcomes = crm
	})
	owner, ws := setupOwner(t, e.h)
	base := "/v1/workspaces/" + ws
	upload := base64.StdEncoding.EncodeToString(testPlugin(t, "engine/internal/api/testdata/capabilityplugin", "1.0.0"))
	p := owner.must(201, "POST", base+"/plugins/packages", map[string]string{"upload": upload})
	plugin := owner.must(201, "POST", base+"/plugins", map[string]any{"digest": p["digest"]})["connector"].(string)
	provider := func(path string) map[string]any {
		t.Helper()
		list := owner.must(200, "GET", path+"/ai-settings", nil)["providers"].([]any)
		var found map[string]any
		for _, raw := range list {
			v := raw.(map[string]any)
			if v["connector"] == plugin {
				if found != nil {
					t.Fatal("duplicated model provider")
				}
				found = v
			}
		}
		return found
	}
	otherWS := owner.must(201, "POST", "/v1/workspaces", map[string]string{"name": "Workspace without plugin"})["id"].(string)
	if p := provider(base); p == nil || p["name"] != "Example provider" || len(p["connections"].([]any)) != 0 || p["pricing_url"] != nil || provider("/v1/workspaces/"+otherWS) != nil {
		t.Fatalf("installed model visibility: %v", p)
	}
	connection := owner.must(201, "POST", base+"/integrations", map[string]any{
		"connector": plugin, "credentials": map[string]string{"api_key": "test_not_a_real_provider_key"},
	})["id"].(string)
	owner.must(200, "PATCH", base+"/integrations/"+connection, map[string]any{"config": map[string]bool{"push_meetings": true}})
	crmPath := base + "/outcomes/syncs"
	status := owner.must(200, "GET", crmPath, nil)
	if !slices.ContainsFunc(status["data"].([]any), func(row any) bool { return row.(map[string]any)["integration_id"] == connection }) {
		t.Fatalf("CRM plugin with only the push interface is missing from sync status: %v", status)
	}
	crmCtx, stopCRM := context.WithCancel(ctx)
	crmDone := make(chan struct{})
	go func() { defer close(crmDone); crm.Run(crmCtx) }()
	defer func() { stopCRM(); <-crmDone }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		var queued bool
		if err := e.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM jobs WHERE workspace_id=$1 AND kind=$2 AND payload->>'integration_id'=$3)`,
			ws, outcomes.JobSync, connection).Scan(&queued); err != nil {
			t.Fatal(err)
		}
		if queued {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("scheduler omitted the CRM plugin with only the push interface")
		}
		time.Sleep(25 * time.Millisecond)
	}
	owner.must(202, "POST", crmPath+"/"+connection+"/run", nil)

	o, err := e.integrations.Open(ctx, e.pool, ws, connection)
	if err != nil {
		t.Fatal(err)
	}
	model, ok := connectors.As[connectors.ChatModelProvider](o.Connector)
	if !ok {
		t.Fatal("chat model interface missing")
	}
	var streamed strings.Builder
	for _, listener := range []func(string){nil, func(chunk string) { streamed.WriteString(chunk) }} {
		response, err := model.ChatModel(ctx, o.Client, o.Creds, "example-model", llm.Request{System: "Example request"}, listener)
		if err != nil || response.Message.Text != "Example answer" {
			t.Fatalf("streaming plugin lost its final response: %+v %v", response, err)
		}
	}
	if streamed.String() != "Example answer" {
		t.Fatalf("stream callback got %q", streamed.String())
	}
	verifier, ok := connectors.As[connectors.FallbackVerifier](o.Connector)
	if !ok {
		t.Fatal("fallback verifier interface missing")
	}
	verified, err := verifier.VerifyWith(ctx, o.Client, o.Creds, "buyer@acme.example", func(_ context.Context, email string) (connectors.Verification, error) {
		return connectors.Verification{Email: email, Status: "deliverable", NotCatchAll: true, CostMicros: 100}, nil
	})
	if err != nil || verified.Status != "deliverable" || !verified.NotCatchAll || verified.CostMicros != 100 {
		t.Fatalf("WASM fallback lost the domain result or reported cost: %+v %v", verified, err)
	}
	media, ok := connectors.As[connectors.MediaGenerator](o.Connector)
	if !ok {
		t.Fatal("media interface missing")
	}
	ref := make([]byte, connectorplugin.MediaChunkMax+3)
	copy(ref[connectorplugin.MediaChunkMax:], []byte{1, 2, 3})
	run, err := media.StartMedia(ctx, o.Client, o.Creds, connectors.MediaRequest{Files: []connectors.MediaFile{
		{As: "image_url", Name: "reference.png", ContentType: "image/png", Data: ref},
	}})
	if err != nil || run.RunID != "reference-read" {
		t.Fatalf("WASM media request lost its reference: %+v %v", run, err)
	}

	if len(plugin) != 73 {
		t.Fatalf("fixture should exercise the largest valid connector ID, got %d characters", len(plugin))
	}
	otherConn := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": plugin, "name": "Second model key", "credentials": map[string]string{"api_key": "test_not_a_real_provider_key"}})["id"].(string)
	pick := provider(base)["connections"].([]any)
	if len(pick) != 2 || pick[0].(map[string]any)["id"] != connection || pick[1].(map[string]any)["id"] != otherConn {
		t.Fatalf("grouped model picker: %v", pick)
	}
	owner.must(200, "PUT", base+"/ai-settings", map[string]any{"integration_id": connection, "model": "example-model", "input_cents_per_million": 500, "output_cents_per_million": 1, "monthly_limit_cents": 1})
	if _, err := e.srv.JourneyAI().Ask(ctx, ws, journeys.AIQuestion{Prompt: "Fixture", MaxWords: 5, Ref: "fixture-ai"}); err != nil {
		t.Fatal(err)
	}
	if view := owner.must(200, "GET", base+"/ai-usage", nil); view["spent_cents"] != float64(1) {
		t.Fatalf("model plugin with a long ID was omitted from the budget ledger: %v", view["spent_cents"])
	}
	var budget *journeys.AIError
	if _, err := e.srv.JourneyAI().Ask(ctx, ws, journeys.AIQuestion{Prompt: "Another fixture", MaxWords: 5, Ref: "fixture-ai-2"}); !errors.As(err, &budget) || budget.Code != "ai_budget_reached" {
		t.Fatalf("booked spend did not stop the next call: %v", err)
	}

	var firstBrand string
	if err := e.pool.QueryRow(ctx, `SELECT outflare_first_brand($1)::text`, ws).Scan(&firstBrand); err != nil {
		t.Fatal(err)
	}
	brandPath := "/v1/brands/" + firstBrand
	asset := owner.must(201, "POST", brandPath+"/assets", map[string]any{"kind": "other", "filename": "reference.png", "data": testPNG(t, 20, 20, 92)})["id"]
	generations := brandPath + "/generations"
	newGeneration := func(asset any) string {
		t.Helper()
		return owner.must(201, "POST", generations, map[string]any{"provider": plugin, "kind": "image", "model": "example-model", "prompt": "Use the reference", "references": []any{map[string]any{"asset_id": asset, "as": "image_url"}}})["id"].(string)
	}
	runGeneration := func(id string) map[string]any {
		t.Helper()
		if err := e.srv.RunGeneration(ctx, ws, id); err != nil {
			t.Fatal(err)
		}
		return owner.must(200, "GET", generations+"/"+id, nil)
	}
	genID := newGeneration(asset)
	for range 2 {
		runGeneration(genID)
	}
	if g := owner.must(200, "GET", generations+"/"+genID, nil); g["status"] != "done" || g["asset_id"] == nil {
		t.Fatalf("async media could not use its reference while polling: %v", g)
	}
	person := owner.must(201, "POST", brandPath+"/assets", map[string]any{
		"kind": "person", "filename": "reference.png", "data": testPNG(t, 20, 20, 55), "consent": map[string]bool{"confirmed": true},
	})["id"].(string)
	genID = newGeneration(person)
	runGeneration(genID)
	owner.must(200, "PATCH", brandPath+"/assets/"+person, map[string]any{"consent": map[string]bool{"confirmed": false}})
	if g := runGeneration(genID); g["status"] != "failed" || g["error_code"] != "reference_missing" {
		t.Fatalf("polling exposed a reference after consent was withdrawn: %v", g)
	}

	other := owner.must(201, "POST", base+"/brands", map[string]any{"name": "Other media brand", "website": "media.example"})["id"].(string)
	genID = newGeneration(asset)
	runGeneration(genID)
	owner.must(200, "PATCH", base+"/integrations/"+connection, map[string]any{"brand_id": other})
	if g := runGeneration(genID); g["status"] != "failed" || g["error_code"] != "connector_needed" {
		t.Fatalf("polling used a connection reassigned to another brand: %v", g)
	}
	owner.must(200, "PATCH", base+"/plugins/"+plugin, map[string]any{"generation": 1, "status": "disabled"})
	if p := provider(base); p != nil {
		t.Fatalf("disabled model offered: %v", p)
	}

}

func testPlugin(t *testing.T, dir, version string) []byte {
	t.Helper()
	root := filepath.Join("..", "..", "..")
	source := filepath.Join(root, dir)
	binary := filepath.Join(t.TempDir(), "connector.wasm")
	cmd := exec.Command("go", "build", "-buildmode=c-shared", "-o", binary, "./"+dir)
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GOOS=wasip1", "GOARCH=wasm", "CGO_ENABLED=0")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build plugin: %v %s", err, b)
	}
	files := map[string][]byte{}
	for name, path := range map[string]string{"connector.wasm": binary, "plugin.json": filepath.Join(source, "plugin.json"), "tests.json": filepath.Join(source, "tests.json"), "LICENSE": filepath.Join(root, "integrations", "LICENSE")} {
		b, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		files[name] = b
	}
	var metadata map[string]any
	if err := json.Unmarshal(files["plugin.json"], &metadata); err != nil {
		t.Fatal(err)
	}
	metadata["version"] = version
	var err error
	files["plugin.json"], err = json.Marshal(metadata)
	if err != nil {
		t.Fatal(err)
	}
	b, err := plugins.Pack(files)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
