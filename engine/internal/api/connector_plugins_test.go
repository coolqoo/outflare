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

	"github.com/jackc/pgx/v5"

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
	q.Only = []string{adsync.JobSync, adsync.JobChangeEvents}
	q.PollInterval = 25 * time.Millisecond
	e.ads.Register(q)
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
}

func TestConnectorPluginPaymentsBudgetAndMedia(t *testing.T) {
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

	paymentPath := base + "/integrations/" + connection + "/payment-sync"
	owner.must(200, "GET", paymentPath, nil)
	polls, stopPolls := context.WithCancel(ctx)
	scheduleDone := make(chan struct{})
	go func() { defer close(scheduleDone); e.srv.RunPayments(polls) }()
	defer func() { stopPolls(); <-scheduleDone }()
	deadline = time.Now().Add(10 * time.Second)
	for {
		var queued bool
		if err := e.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM jobs WHERE workspace_id=$1 AND kind='payments.sync'
			AND payload->>'integration_id'=$2 AND idempotency_key NOT LIKE '%:now:%')`, ws, connection).Scan(&queued); err != nil {
			t.Fatal(err)
		}
		if queued {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("scheduled payment sync omitted the plugin")
		}
		time.Sleep(25 * time.Millisecond)
	}
	owner.must(202, "POST", paymentPath, nil)
	q := jobs.New(e.pool, slog.New(slog.NewTextHandler(io.Discard, nil)))
	q.Only = []string{"payments.sync", "partners.billing_conversion"}
	q.PollInterval = 25 * time.Millisecond
	e.srv.RegisterJobs(q)
	worker, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); _ = q.Run(worker, 1) }()
	defer func() { cancel(); <-done }()
	waitFor(t, owner, paymentPath, func(view map[string]any) bool { return view["last_success_at"] != nil })

	other := owner.must(201, "POST", base+"/brands", map[string]any{"name": "Other billing brand", "website": "merchant.example"})["id"].(string)
	genID = newGeneration(asset)
	runGeneration(genID)
	owner.must(200, "PATCH", base+"/integrations/"+connection, map[string]any{"brand_id": other})
	if g := runGeneration(genID); g["status"] != "failed" || g["error_code"] != "connector_needed" {
		t.Fatalf("polling used a connection reassigned to another brand: %v", g)
	}
	ambiguous := owner.must(201, "POST", base+"/integrations", map[string]any{
		"name": "Shared billing", "connector": plugin, "brand_kind": "shared", "brand_ids": []string{firstBrand, other},
		"credentials": map[string]string{"api_key": "test_not_a_real_shared_key"},
	})["id"].(string)
	owner.must(409, "POST", base+"/integrations/"+ambiguous+"/payment-sync", nil)
	merchantBrand := "/v1/brands/" + other
	program := owner.must(201, "POST", merchantBrand+"/partner-programs", map[string]any{
		"name": "Example affiliates", "kind": "affiliate", "sales_source": plugin,
	})["id"].(string)
	if view := owner.must(200, "PATCH", merchantBrand+"/partner-programs/"+program, map[string]any{"sales_source": plugin}); view["sales_source"] != plugin {
		t.Fatalf("program did not keep its installed payment plugin: %v", view)
	}
	owner.must(201, "POST", merchantBrand+"/partners", map[string]any{"program": program, "email": "partner@acme.example", "code": "example-partner"})
	for _, account := range []string{"one", "two"} {
		buyer := owner.must(201, "POST", merchantBrand+"/records", map[string]any{
			"type": "person", "name": "Example buyer " + account,
			"identities": []map[string]any{{"namespace": "user_id", "value": "example-buyer-" + account, "verified": true}},
		})["id"].(string)
		owner.must(201, "POST", merchantBrand+"/partner-conversions", map[string]any{
			"type": "signup", "program": program, "record_id": buyer, "ref": "example-partner", "occurred_at": "2026-11-29T12:00:00Z",
		})
	}
	var merchantIDs []string
	for _, key := range []string{"test_merchant_one", "test_merchant_two"} {
		id := owner.must(201, "POST", base+"/integrations", map[string]any{"name": key, "connector": plugin, "brand_kind": "shared", "brand_ids": []string{other}, "credentials": map[string]string{"api_key": key}})["id"].(string)
		merchantIDs = append(merchantIDs, id)
		path := base + "/integrations/" + id + "/payment-sync"
		owner.must(202, "POST", path, nil)
		waitFor(t, owner, path, func(view map[string]any) bool { return view["last_success_at"] != nil })
	}
	var records, brands, payments, refunds, refs int
	if err := e.pool.QueryRow(ctx, `
		SELECT count(DISTINCT record_id), count(DISTINCT t.brand_id),
		 count(*) FILTER(WHERE t.kind='payment'), count(*) FILTER(WHERE t.kind='refund'),
		 count(*) FILTER(WHERE t.kind='refund' AND EXISTS (SELECT 1 FROM transactions p
		   WHERE p.workspace_id=t.workspace_id AND p.brand_id=t.brand_id AND p.source=t.source AND p.source_id=t.refund_of AND p.record_id=t.record_id))
		FROM transactions t WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.source=$3`, ws, other, plugin).Scan(&records, &brands, &payments, &refunds, &refs); err != nil {
		t.Fatal(err)
	}
	if records != 2 || brands != 1 || payments != 2 || refunds != 2 || refs != 2 {
		t.Fatalf("merchant records=%d brands=%d payments=%d refunds=%d refund links=%d", records, brands, payments, refunds, refs)
	}
	var events, wrongBrand, linkedEvents int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FILTER(WHERE brand_id=$2),count(*) FILTER(WHERE brand_id IS DISTINCT FROM $2)
		FROM customer_events WHERE workspace_id=$1 AND source=$3 AND name IN ('payment.succeeded','payment.refunded')`, ws, other, plugin).Scan(&events, &wrongBrand); err != nil {
		t.Fatal(err)
	}
	if events != 4 || wrongBrand != 0 {
		t.Fatalf("payment events=%d wrong brand=%d", events, wrongBrand)
	}
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM transactions t JOIN customer_events e
		ON e.workspace_id=t.workspace_id AND e.brand_id=t.brand_id AND e.record_id=t.record_id
		AND e.message_id=t.source || CASE WHEN t.kind='refund' THEN ':refund:' ELSE ':charge:' END || t.brand_id || ':' || t.source_id
		WHERE t.workspace_id=$1 AND t.brand_id=$2 AND t.source=$3`, ws, other, plugin).Scan(&linkedEvents); err != nil {
		t.Fatal(err)
	}
	if linkedEvents != 4 {
		t.Fatalf("payments and refunds linked to %d of 4 customer events", linkedEvents)
	}
	deadline = time.Now().Add(10 * time.Second)
	for {
		var sales, refunds int
		if err := e.pool.QueryRow(ctx, `SELECT count(*) FILTER(WHERE type='sale'), count(*) FILTER(WHERE type='refund')
			FROM partner_conversions WHERE workspace_id=$1 AND brand_id=$2 AND program_id=$3 AND source='billing'`,
			ws, other, program).Scan(&sales, &refunds); err != nil {
			t.Fatal(err)
		}
		if sales == 2 && refunds == 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the payment plugin credited %d partner sales and %d refunds, want two each", sales, refunds)
		}
		time.Sleep(25 * time.Millisecond)
	}
	transactions := merchantBrand + "/transactions"
	waitingRefund := map[string]any{"kind": "refund", "user_id": "example-buyer-one", "source_id": "example-early-refund",
		"refund_of": "outage-payment", "amount_minor": 150, "currency": "USD"}
	pending := owner.must(201, "POST", transactions, waitingRefund)
	if pending["refund_of"] != "outage-payment" {
		t.Fatalf("refund did not retain its unresolved reference: %v", pending)
	}
	merchant := merchantIDs[0]
	owner.must(200, "PATCH", base+"/integrations/"+merchant, map[string]any{"credentials": map[string]string{"api_key": "test_merchant_one_recovery"}})
	if _, err := e.pool.Exec(ctx, `UPDATE payment_syncs SET changes_cursor='expired',last_success_at=NULL,ledger_from='2026-11-30T00:00:00Z'
		WHERE workspace_id=$1 AND integration_id=$2`, ws, merchant); err != nil {
		t.Fatal(err)
	}
	if _, err := jobs.Enqueue(ctx, e.pool, jobs.NewJob{Kind: "payments.sync", WorkspaceID: &ws, Payload: map[string]string{"integration_id": merchant}}); err != nil {
		t.Fatal(err)
	}
	waitFor(t, owner, base+"/integrations/"+merchant+"/payment-sync", func(view map[string]any) bool { return view["phase"] == "backfill" && view["last_success_at"] != nil })
	if err := e.srv.SyncPayments(ctx, ws, merchant); err != nil {
		t.Fatal(err)
	}
	var paymentID, recordID string
	if err := e.pool.QueryRow(ctx, `SELECT source_id,record_id FROM transactions WHERE workspace_id=$1 AND brand_id=$2 AND source=$3
		AND source_id LIKE '%:id:outage-payment'`, ws, other, plugin).Scan(&paymentID, &recordID); err != nil {
		t.Fatalf("cursor recovery lost the outage payment: %v", err)
	}
	var old int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM transactions WHERE workspace_id=$1 AND brand_id=$2 AND source=$3
		AND source_id LIKE '%:id:historical-payment'`, ws, other, plugin).Scan(&old); err != nil || old != 0 {
		t.Fatalf("cursor recovery booked %d payments before the ledger started: %v", old, err)
	}
	for range 2 {
		linked := owner.must(200, "POST", transactions, waitingRefund)
		if linked["id"] != pending["id"] || linked["refund_of"] != paymentID {
			t.Fatalf("retry did not link the existing refund to its now-synced payment: %v", linked)
		}
	}
	var countedRefund int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM customer_events WHERE workspace_id=$1 AND brand_id=$2 AND name='payment.refunded'
		AND properties->>'transaction_id'=$3 AND properties->>'payment_id'=$4`, ws, other, pending["id"], paymentID).
		Scan(&countedRefund); err != nil || countedRefund != 1 {
		t.Fatalf("retry emitted %d refund events, want one: %v", countedRefund, err)
	}
	var linkedAudit int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM audit_events WHERE workspace_id=$1 AND action='transaction.refund_linked' AND target_id=$2`,
		ws, pending["id"]).Scan(&linkedAudit); err != nil || linkedAudit != 1 {
		t.Fatalf("retry recorded %d refund links, want one: %v", linkedAudit, err)
	}
	duplicate := owner.must(200, "POST", transactions, map[string]any{"kind": "payment", "record_id": recordID,
		"source_id": paymentID, "amount_minor": 900, "currency": "USD", "occurred_at": "2026-12-01T13:00:00Z"})
	if duplicate["source_id"] != paymentID {
		t.Fatalf("API did not match the plugin's raw payment reference: %v", duplicate)
	}
	var otherBuyer, otherCharge string
	if err := e.pool.QueryRow(ctx, `SELECT record_id,source_id FROM transactions WHERE workspace_id=$1 AND brand_id=$2 AND source=$3 AND kind='payment'
		AND source_id LIKE '%:id:123' AND record_id<>$4`, ws, other, plugin, recordID).Scan(&otherBuyer, &otherCharge); err != nil {
		t.Fatal(err)
	}
	distinct := owner.must(201, "POST", transactions, map[string]any{"kind": "payment", "record_id": otherBuyer,
		"source_id": strings.TrimSuffix(otherCharge, "123") + "outage-payment", "amount_minor": 700, "currency": "USD"})
	if distinct["record_id"] != otherBuyer {
		t.Fatalf("another buyer's same-number payment was matched: %v", distinct)
	}
	lateRefund := owner.must(200, "POST", transactions, map[string]any{"kind": "refund", "record_id": recordID,
		"source_id": "refund-123", "refund_of": "123", "amount_minor": 200, "currency": "USD", "occurred_at": "2026-12-01T14:00:00Z"})
	if lateRefund["source"] != plugin {
		t.Fatalf("a late API report double-counted the plugin refund: %v", lateRefund)
	}
	refund := owner.must(201, "POST", transactions, map[string]any{"kind": "refund", "record_id": recordID,
		"source_id": "outage-partial-refund", "refund_of": "outage-payment", "amount_minor": 300, "currency": "USD"})
	if refund["refund_of"] != paymentID {
		t.Fatalf("API refund did not point to the plugin's charge: %v", refund)
	}
	owner.must(204, "DELETE", base+"/integrations/"+merchant, nil)
	reconnected := owner.must(201, "POST", base+"/integrations", map[string]any{"connector": plugin, "brand_kind": "shared", "brand_ids": []string{other},
		"credentials": map[string]string{"api_key": "test_merchant_one"}})["id"].(string)
	if err := e.srv.SyncPayments(ctx, ws, reconnected); err != nil {
		t.Fatal(err)
	}
	var repeat int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM customer_events WHERE workspace_id=$1 AND brand_id=$2 AND source=$3
		AND name='payment.succeeded' AND properties->>'payment_id'='123'`, ws, other, plugin).Scan(&repeat); err != nil || repeat != 2 {
		t.Fatalf("reconnecting the same merchant produced %d same-ID events: %v", repeat, err)
	}
	owner.must(200, "PATCH", base+"/integrations/"+reconnected, map[string]any{"credentials": map[string]string{"api_key": "test_merchant_three"}})
	if err := e.srv.SyncPayments(ctx, ws, reconnected); err != nil {
		t.Fatal(err)
	}
	if err := e.pool.QueryRow(ctx, `SELECT count(*),count(DISTINCT record_id) FROM transactions WHERE workspace_id=$1 AND brand_id=$2
		AND source=$3 AND kind='payment' AND source_id LIKE '%:id:123'`, ws, other, plugin).Scan(&repeat, &records); err != nil || repeat != 3 || records != 3 {
		t.Fatalf("replacing the key did not isolate all three merchants: payments=%d buyers=%d error=%v", repeat, records, err)
	}
	var subscriptions int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM payment_subscriptions WHERE workspace_id=$1 AND brand_id=$2 AND integration_id=$3`,
		ws, other, reconnected).Scan(&subscriptions); err != nil || subscriptions != 2 {
		t.Fatalf("replacing the merchant key left %d subscriptions on the connection: %v", subscriptions, err)
	}
	list := owner.must(200, "GET", "/v1/brands/"+other+"/billing-subscriptions", nil)["data"].([]any)
	starts := map[string]string{"Merchant one": "2026-11-30T12:00:00Z", "Merchant two": "2026-11-30T12:00:00Z", "Merchant three": "2026-12-01T12:00:00Z"}
	if len(list) != len(starts) {
		t.Fatalf("unexpected subscriptions: %v", list)
	}
	for _, row := range list {
		s := row.(map[string]any)
		started, err := time.Parse(time.RFC3339, s["started_at"].(string))
		if err != nil || s["source_id"] != "123" || started.UTC().Format(time.RFC3339) != starts[s["plan"].(string)] {
			t.Fatalf("subscription lost its external ID or start date: %v", s)
		}
	}
}

func TestPluginBillingMatchesReportedConversions(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		charge, refund, net       int
		reportFirst, lateReferral bool
	}{
		{name: "sale reported while queued", charge: 10000, reportFirst: true, net: 2000},
		{name: "tax included in queued sale", charge: 10800, reportFirst: true, net: 2160},
		{name: "partial refund reported before sync", charge: 10000, refund: 2000, net: 1600},
		{name: "full refund after late referral", charge: 10000, lateReferral: true, refund: 10000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := freshEnv(t)
			owner, ws := setupOwner(t, e.h)
			ctx := t.Context()
			var brand string
			if err := e.pool.QueryRow(ctx, `SELECT outflare_first_brand($1)::text`, ws).Scan(&brand); err != nil {
				t.Fatal(err)
			}
			base := "/v1/brands/" + brand
			const provider = "plugin_example__billing"
			program := owner.must(201, "POST", base+"/partner-programs", map[string]any{"name": "Example affiliates", "kind": "affiliate"})["id"].(string)
			if _, err := e.pool.Exec(ctx, `UPDATE partner_programs SET sales_source=$4 WHERE workspace_id=$1 AND brand_id=$2 AND id=$3`,
				ws, brand, program, provider); err != nil {
				t.Fatal(err)
			}
			owner.must(201, "POST", base+"/partners", map[string]any{"program": program, "email": "partner@acme.example", "code": "example-partner"})
			buyer := owner.must(201, "POST", base+"/records", map[string]any{"type": "person", "name": "Example buyer"})["id"].(string)
			conversions := base + "/partner-conversions"
			if !tc.lateReferral {
				owner.must(201, "POST", conversions, map[string]any{"type": "signup", "program": program, "record_id": buyer, "ref": "example-partner"})
			}

			const merchant = "1f0a8760-1e3d-4fb6-ae10-e595deec60c0"
			const saleID = merchant + ":id:123"
			at := time.Now().UTC().Truncate(time.Second)
			if _, err := e.pool.Exec(ctx, `INSERT INTO transactions (workspace_id,brand_id,record_id,kind,amount_minor,currency,brand_currency,source,source_id,occurred_at)
				VALUES ($1,$2,$3,'payment',$4,'USD','USD',$5,$6,$7)`, ws, brand, buyer, tc.charge, provider, saleID, at); err != nil {
				t.Fatal(err)
			}
			queue := func(kind, name, messageID, externalID, refundOf string, amount int) int64 {
				t.Helper()
				props := map[string]any{"payment_id": "123", "payment_source_id": saleID, "amount_minor": amount, "currency": "USD"}
				if kind == "refund" {
					props["refund_id"] = "R1"
				}
				if _, err := e.pool.Exec(ctx, `INSERT INTO customer_events (workspace_id,brand_id,record_id,kind,name,source,message_id,properties,occurred_at)
					VALUES ($1,$2,$3,'track',$4,$5,$6,$7,$8)`, ws, brand, buyer, name, provider, messageID, props, at); err != nil {
					t.Fatal(err)
				}
				id, err := jobs.Enqueue(ctx, e.pool, jobs.NewJob{Kind: "partners.billing_conversion", WorkspaceID: &ws, MaxAttempts: 1,
					Payload: map[string]any{"provider": provider, "brand": brand, "type": kind, "record_id": buyer,
						"external_id": externalID, "refund_of": refundOf, "amount_minor": amount, "currency": "USD", "at": at}})
				if err != nil {
					t.Fatal(err)
				}
				return id
			}
			q := jobs.New(e.pool, slog.New(slog.DiscardHandler))
			q.Only = []string{"partners.billing_conversion"}
			e.srv.RegisterJobs(q)
			run := func(id int64) {
				t.Helper()
				worker, cancel := context.WithCancel(ctx)
				done := make(chan struct{})
				go func() { defer close(done); _ = q.Run(worker, 1) }()
				defer func() { cancel(); <-done }()
				deadline := time.Now().Add(5 * time.Second)
				for {
					var status, detail string
					if err := e.pool.QueryRow(ctx, `SELECT status,COALESCE(last_error,'') FROM jobs WHERE id=$1`, id).Scan(&status, &detail); err != nil {
						t.Fatal(err)
					}
					if status == "succeeded" {
						return
					}
					if status == "dead" || time.Now().After(deadline) {
						t.Fatalf("billing job %d %s: %s", id, status, detail)
					}
					time.Sleep(20 * time.Millisecond)
				}
			}

			saleJob := queue("sale", "payment.succeeded", provider+":charge:"+brand+":"+saleID, saleID, "", tc.charge)
			reportSale := func() {
				t.Helper()
				owner.must(201, "POST", conversions, map[string]any{"type": "sale", "program": program, "record_id": buyer,
					"ref": "example-partner", "external_id": "123", "amount_cents": 10000, "currency": "USD"})
			}
			if tc.reportFirst {
				reportSale()
			}
			run(saleJob)
			if tc.lateReferral {
				reportSale()
			} else if tc.refund > 0 {
				owner.must(201, "POST", conversions, map[string]any{"type": "refund", "program": program, "refund_of": "123",
					"external_id": "R1", "amount_cents": tc.refund})
			}
			if tc.refund > 0 {
				run(queue("refund", "payment.refunded", provider+":refund:"+brand+":"+merchant+":rf:R1", merchant+":id:R1", saleID, tc.refund))
			}
			var sales, refunded, net int
			if err := e.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE type='sale'), COALESCE(sum(amount_cents) FILTER (WHERE type='refund'),0),
				(SELECT COALESCE(sum(amount_cents),0) FROM partner_rewards WHERE workspace_id=$1 AND brand_id=$2 AND program_id=$3 AND status<>'rejected')
				FROM partner_conversions WHERE workspace_id=$1 AND brand_id=$2 AND program_id=$3`, ws, brand, program).
				Scan(&sales, &refunded, &net); err != nil || sales != 1 || refunded != tc.refund || net != tc.net {
				t.Fatalf("sales=%d, refunded=%d, net commission=%d, want 1/%d/%d: %v", sales, refunded, net, tc.refund, tc.net, err)
			}
		})
	}
}

func TestPluginPartnerSaleKeepsReportedID(t *testing.T) {
	const provider = "plugin_example__billing"
	const charge = "1f0a8760-1e3d-4fb6-ae10-e595deec60c0:id:P-82"
	for _, tc := range []struct{ reported, refundOf string }{{"O-41", charge}, {"P-82", "P-82"}} {
		t.Run(tc.reported, func(t *testing.T) {
			e := freshEnv(t)
			owner, ws := setupOwner(t, e.h)
			ctx := t.Context()
			var brand string
			if err := e.pool.QueryRow(ctx, `SELECT outflare_first_brand($1)::text`, ws).Scan(&brand); err != nil {
				t.Fatal(err)
			}
			base := "/v1/brands/" + brand
			program := owner.must(201, "POST", base+"/partner-programs", map[string]any{"name": "Example affiliates", "kind": "affiliate"})["id"]
			owner.must(201, "POST", base+"/partners", map[string]any{"program": program, "email": "partner@acme.example", "code": "example-partner"})
			buyer := owner.must(201, "POST", base+"/records", map[string]any{"type": "person", "name": "Example buyer"})["id"]
			conversions := base + "/partner-conversions"
			owner.must(201, "POST", conversions, map[string]any{"type": "signup", "program": program, "record_id": buyer, "ref": "example-partner"})
			if _, err := e.pool.Exec(ctx, `INSERT INTO transactions (workspace_id,brand_id,record_id,kind,amount_minor,currency,brand_currency,source,source_id,occurred_at)
				VALUES ($1,$2,$3,'payment',10000,'USD','USD',$4,$5,now()-interval '1 minute')`, ws, brand, buyer, provider, charge); err != nil {
				t.Fatal(err)
			}
			if _, err := e.pool.Exec(ctx, `INSERT INTO customer_events (workspace_id,brand_id,record_id,kind,name,source,message_id,properties,occurred_at)
				VALUES ($1,$2,$3,'track','payment.succeeded',$4,$5,$6,now()-interval '1 minute')`, ws, brand, buyer, provider,
				provider+":charge:"+brand+":"+charge, map[string]any{"payment_id": "P-82", "payment_source_id": charge, "amount_minor": 10000, "currency": "USD"}); err != nil {
				t.Fatal(err)
			}
			sale := map[string]any{"type": "sale", "program": program, "record_id": buyer, "external_id": tc.reported, "amount_cents": 10000, "currency": "USD"}
			original := owner.must(201, "POST", conversions, sale)["conversion"].(map[string]any)
			for _, id := range []string{tc.reported, charge} {
				sale["external_id"] = id
				got := owner.must(200, "POST", conversions, sale)
				if got["duplicate"] != true || got["conversion"].(map[string]any)["id"] != original["id"] {
					t.Fatalf("%s did not return the same sale: %v", id, got)
				}
			}
			var sales, payments, net int
			if err := e.pool.QueryRow(ctx, `SELECT count(*),
				(SELECT count(*) FROM transactions WHERE workspace_id=$1 AND brand_id=$2 AND kind='payment'),
				(SELECT COALESCE(sum(amount_cents),0) FROM partner_rewards WHERE workspace_id=$1 AND brand_id=$2 AND program_id=$3 AND status<>'rejected')
				FROM partner_conversions WHERE workspace_id=$1 AND brand_id=$2 AND program_id=$3 AND type='sale'`, ws, brand, program).
				Scan(&sales, &payments, &net); err != nil || sales != 1 || payments != 1 || net != 2000 {
				t.Fatalf("sales=%d payments=%d net=%d, want 1/1/2000: %v", sales, payments, net, err)
			}
			refund := owner.must(201, "POST", conversions, map[string]any{"type": "refund", "program": program, "refund_of": tc.refundOf, "external_id": "example-refund"})
			if original["external_id"] != tc.reported || refund["conversion"].(map[string]any)["refund_of"] != original["id"] {
				t.Fatalf("sale and refund did not keep the reported reference: %v %v", original, refund)
			}
			if err := e.pool.QueryRow(ctx, `SELECT COALESCE(sum(amount_cents),0) FROM partner_rewards
				WHERE workspace_id=$1 AND brand_id=$2 AND program_id=$3 AND status<>'rejected'`, ws, brand, program).Scan(&net); err != nil || net != 0 {
				t.Fatalf("net commission after full refund = %d, want zero: %v", net, err)
			}
		})
	}
}

func TestPluginSyncDeduplicatesReportedPayments(t *testing.T) {
	if os.Getenv("TEST_DATABASE_URL") == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	upload := base64.StdEncoding.EncodeToString(testPlugin(t, "engine/internal/api/testdata/capabilityplugin", "1.0.0"))
	for _, tc := range []struct {
		name, merchant, order           string
		payments, revenue, refunds, net int
	}{
		{name: "backend first", merchant: "tax", order: "backend", payments: 1, revenue: 10000, net: 2000},
		{name: "plugin first", merchant: "tax", order: "plugin", payments: 1, revenue: 10800, net: 2160},
		{name: "refund before sales source switch", merchant: "paid", order: "switch", payments: 1, revenue: 10000, refunds: 2000, net: 1600},
		{name: "two merchants with the same raw ID", merchant: "charge", order: "two", payments: 2, revenue: 20000, refunds: 2000, net: 3600},
		{name: "pending API payment before connecting merchants", merchant: "tax", order: "pending"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			rt, err := plugins.NewRuntime(ctx)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = rt.Close(context.Background()) })
			e := freshEnvWith(t, func(opts *api.Options) {
				opts.Files = &memBlobs{m: map[string][]byte{}}
				opts.Integrations.Plugins = &plugins.Store{Pool: opts.Integrations.Pool, Runtime: rt}
			})
			owner, ws := setupOwner(t, e.h)
			base := "/v1/workspaces/" + ws
			p := owner.must(201, "POST", base+"/plugins/packages", map[string]string{"upload": upload})
			provider := owner.must(201, "POST", base+"/plugins", map[string]any{"digest": p["digest"]})["connector"].(string)
			connect := func(merchant string) string {
				t.Helper()
				return owner.must(201, "POST", base+"/integrations", map[string]any{
					"connector": provider, "credentials": map[string]string{"api_key": "test_merchant_" + merchant},
				})["id"].(string)
			}
			var connection string
			if tc.order != "pending" {
				connection = connect(tc.merchant)
			}
			var brand string
			if err := e.pool.QueryRow(ctx, `SELECT outflare_first_brand($1)::text`, ws).Scan(&brand); err != nil {
				t.Fatal(err)
			}
			brandPath := "/v1/brands/" + brand
			source := provider
			if tc.order == "switch" {
				source = "transactions"
			}
			program := owner.must(201, "POST", brandPath+"/partner-programs", map[string]any{
				"name": "Example affiliates", "kind": "affiliate", "sales_source": source,
			})["id"].(string)
			owner.must(201, "POST", brandPath+"/partners", map[string]any{"program": program, "email": "partner@acme.example", "code": "example-partner"})
			const buyer = "example-buyer-one"
			owner.must(201, "POST", brandPath+"/partner-conversions", map[string]any{"type": "signup", "program": program,
				"customer_id": buyer, "ref": "example-partner", "occurred_at": "2026-11-29T12:00:00Z"})

			e.runCRMImports(t)
			waitBilling := func(provider string, want int) {
				t.Helper()
				deadline := time.Now().Add(10 * time.Second)
				for {
					var total, done int
					if err := e.pool.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE status='succeeded') FROM jobs
						WHERE workspace_id=$1 AND kind='partners.billing_conversion' AND payload->>'provider'=$2`, ws, provider).Scan(&total, &done); err != nil {
						t.Fatal(err)
					}
					if total == done && done >= want {
						return
					}
					if time.Now().After(deadline) {
						t.Fatalf("%s billing jobs completed: %d, want %d", provider, done, want)
					}
					time.Sleep(20 * time.Millisecond)
				}
			}
			payment := func(status int, reference string) map[string]any {
				t.Helper()
				return owner.must(status, "POST", brandPath+"/transactions", map[string]any{"kind": "payment", "amount_minor": 10000,
					"currency": "USD", "source_id": reference, "user_id": buyer})
			}
			order := func(reference string, rejected bool) {
				t.Helper()
				reply := owner.must(200, "POST", base+"/customer-events", map[string]any{"type": "track", "userId": buyer, "event": "Order Completed",
					"messageId": "example-order-" + reference, "timestamp": "2026-11-30T12:00:00Z",
					"properties": map[string]any{"order_id": "example-shop-order", "payment_id": reference, "revenue": 100, "currency": "USD"}})
				if (reply["rejected"] == float64(1)) != rejected {
					t.Fatalf("order result: %v", reply)
				}
			}
			sale := func(status int, reference string) {
				t.Helper()
				owner.must(status, "POST", brandPath+"/partner-conversions", map[string]any{"type": "sale", "program": program,
					"customer_id": buyer, "external_id": reference, "amount_cents": 10000, "currency": "USD"})
			}
			sync := func(connection string) {
				t.Helper()
				if err := e.srv.SyncPayments(ctx, ws, connection); err != nil {
					t.Fatal(err)
				}
			}
			switch tc.order {
			case "backend":
				order("123", false)
				payment(200, "123")
				sync(connection)
				waitBilling(provider, 1)
				sale(200, "123")
			case "plugin":
				sync(connection)
				waitBilling(provider, 1)
				order("123", false)
				if v := payment(200, "123"); v["amount_minor"] != float64(10800) {
					t.Fatalf("plugin amount lost: %v", v)
				}
				sale(200, "123")
			case "switch":
				payment(201, "123")
				waitBilling(source, 1)
				owner.must(201, "POST", brandPath+"/transactions", map[string]any{"kind": "refund", "amount_minor": 2000,
					"currency": "USD", "source_id": "refund-123", "refund_of": "123", "user_id": buyer})
				waitBilling("", 1)
				owner.must(200, "PATCH", brandPath+"/partner-programs/"+program, map[string]any{"sales_source": provider})
				sync(connection)
				waitBilling(provider, 1)
			case "pending":
				path := brandPath + "/transactions"
				body := map[string]any{"kind": "payment", "status": "pending", "amount_minor": 10000,
					"currency": "USD", "source_id": "bank-42", "user_id": buyer}
				original := owner.must(201, "POST", path, body)
				connect(tc.merchant)
				connect("paid")
				body["status"] = "succeeded"
				for range 2 {
					paid := owner.must(200, "POST", path, body)
					if paid["id"] != original["id"] || paid["status"] != "succeeded" {
						t.Fatalf("existing payment did not settle: %v", paid)
					}
				}
				var events int
				if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM customer_events WHERE workspace_id=$1 AND brand_id=$2
					AND name='payment.succeeded' AND properties->>'transaction_id'=$3`, ws, brand, original["id"]).Scan(&events); err != nil || events != 1 {
					t.Fatalf("settlement stored %d payment events, want one: %v", events, err)
				}
				return
			case "two":
				other := connect("paid")
				payment(400, "123")
				sync(connection)
				sync(other)
				waitBilling(provider, 2)
				waitBilling("", 1)
				payment(400, "123")
				order("123", true)
				sale(400, "123")
				rows, err := e.pool.Query(ctx, `SELECT source_id FROM transactions
					WHERE workspace_id=$1 AND brand_id=$2 AND kind='payment' ORDER BY amount_minor`, ws, brand)
				if err != nil {
					t.Fatal(err)
				}
				references, err := pgx.CollectRows(rows, pgx.RowTo[string])
				if err != nil || len(references) != 2 {
					t.Fatalf("merchant references: %v %v", references, err)
				}
				for _, id := range references {
					if v := payment(200, id); v["source_id"] != id {
						t.Fatalf("full reference matched the wrong payment: %v", v)
					}
					order(id, false)
					sale(200, id)
				}
			}
			var payments, revenue int
			if err := e.pool.QueryRow(ctx, `SELECT count(*),COALESCE(sum(amount_minor),0) FROM transactions
				WHERE workspace_id=$1 AND brand_id=$2 AND kind='payment'`, ws, brand).Scan(&payments, &revenue); err != nil || payments != tc.payments || revenue != tc.revenue {
				t.Fatalf("payments=%d revenue=%d, want %d/%d: %v", payments, revenue, tc.payments, tc.revenue, err)
			}
			var sales, refunded, net int
			if err := e.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE type='sale'), COALESCE(sum(amount_cents) FILTER (WHERE type='refund'),0),
				(SELECT COALESCE(sum(amount_cents),0) FROM partner_rewards WHERE workspace_id=$1 AND brand_id=$2 AND program_id=$3 AND status<>'rejected')
				FROM partner_conversions WHERE workspace_id=$1 AND brand_id=$2 AND program_id=$3`, ws, brand, program).
				Scan(&sales, &refunded, &net); err != nil || sales != tc.payments || refunded != tc.refunds || net != tc.net {
				t.Fatalf("sales=%d refunded=%d net=%d, want %d/%d/%d: %v", sales, refunded, net, tc.payments, tc.refunds, tc.net, err)
			}
			var paymentEvents, refundEvents, refundedRevenue int
			if err := e.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE name='payment.succeeded'), count(*) FILTER (WHERE name='payment.refunded'),
				COALESCE(sum((properties->>'amount_minor')::int) FILTER (WHERE name='payment.refunded'),0)
				FROM customer_events WHERE workspace_id=$1 AND brand_id=$2`, ws, brand).
				Scan(&paymentEvents, &refundEvents, &refundedRevenue); err != nil || paymentEvents != tc.payments || refundEvents > 1 || refundedRevenue != tc.refunds {
				t.Fatalf("payment events=%d refund events=%d refunded revenue=%d: %v", paymentEvents, refundEvents, refundedRevenue, err)
			}
			t.Logf("payments=%d revenue=%d refunded=%d net commission=%d", payments, revenue, refunded, net)

		})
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
