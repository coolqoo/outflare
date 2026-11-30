package api_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/outflareai/outflare/engine/internal/api"
	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/connectors/plugins"
	"github.com/outflareai/outflare/engine/internal/jobs"
	"github.com/outflareai/outflare/engine/internal/track"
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

	b := examplePlugin(t, "1.0.0")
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
	if acct["connector_name"] != "Example verifier" {
		t.Fatalf("connection view: %v", acct)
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
	owner.must(200, "DELETE", p+"?generation=3", nil)
	owner.must(200, "GET", base+"/integrations/"+intID, nil)
	owner.must(200, "PATCH", p, map[string]any{"generation": 4, "status": "enabled"})
	if _, err := e.integrations.Open(ctx, e.pool, ws, intID); err != nil {
		t.Fatalf("recovered connection: %v", err)
	}
	upgrade := owner.must(201, "POST", packagePath, map[string]string{"upload": base64.StdEncoding.EncodeToString(examplePlugin(t, "1.0.1"))})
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

func examplePlugin(t *testing.T, version string) []byte {
	t.Helper()
	root := filepath.Join("..", "..", "..")
	source := filepath.Join(root, "integrations", "plugins", "example")
	binary := filepath.Join(t.TempDir(), "connector.wasm")
	cmd := exec.Command("go", "build", "-buildmode=c-shared", "-o", binary, "./integrations/plugins/example")
	cmd.Dir = root
	cmd.Env = append(os.Environ(), "GOOS=wasip1", "GOARCH=wasm", "CGO_ENABLED=0")
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build plugin: %v %s", err, b)
	}
	files := map[string][]byte{}
	for name, path := range map[string]string{"connector.wasm": binary, "plugin.json": filepath.Join(source, "plugin.json"), "tests.json": filepath.Join(source, "tests.json"), "LICENSE": filepath.Join(source, "LICENSE")} {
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
