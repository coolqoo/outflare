package api_test

import (
	"context"
	"encoding/base64"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/outflareai/outflare/engine/internal/aivis"
	"github.com/outflareai/outflare/engine/internal/api"
	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/connectors/plugins"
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
}
