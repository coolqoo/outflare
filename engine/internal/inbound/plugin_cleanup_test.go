package inbound

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/outflareai/outflare/engine/internal/connectors"
	"github.com/outflareai/outflare/engine/internal/connectors/plugins"
	"github.com/outflareai/outflare/engine/internal/db"
	"github.com/outflareai/outflare/engine/internal/jobs"
	"github.com/outflareai/outflare/engine/internal/secrets"
)

type registeringPlugin struct {
	connectors.HookRegistrar
	started, release chan struct{}
}

func (p registeringPlugin) Definition() connectors.Definition {
	return connectors.Definition{ID: "plugin_example__hook", Name: "Example webhook", Status: connectors.Available}
}

func (p registeringPlugin) PluginVersion() string { return "test_plugin_version" }

func (p registeringPlugin) HookSetup() connectors.HookSetup { return connectors.HookSetup{Auto: true} }

func (p registeringPlugin) RegisterHooks(ctx context.Context, _ *connectors.Client, _ connectors.Creds, _ string) ([]connectors.RemoteHook, error) {
	close(p.started)
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.release:
		return []connectors.RemoteHook{{ID: "example-remote-hook"}}, nil
	}
}

func (p registeringPlugin) DeleteHooks(context.Context, *connectors.Client, connectors.Creds, []string) error {
	return errors.New("the live adapter is no longer available")
}

type registeringSource struct{ registeringPlugin }

func (s registeringSource) Resolve(context.Context, connectors.Querier, string, string) (connectors.Connector, error) {
	return s.registeringPlugin, nil
}

func (s registeringSource) Definitions(context.Context, connectors.Querier, string) ([]connectors.Definition, error) {
	return []connectors.Definition{s.Definition()}, nil
}

func TestPluginHookRegistrationRetainsLateRemoteIDs(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	pool, err := db.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if _, err := db.Migrate(ctx, pool); err != nil {
		t.Fatal(err)
	}
	box, err := secrets.NewBox(base64.StdEncoding.EncodeToString(make([]byte, 32)))
	if err != nil {
		t.Fatal(err)
	}
	p := registeringPlugin{started: make(chan struct{}), release: make(chan struct{})}
	store := &connectors.Store{Box: box, Pool: pool, Plugins: registeringSource{p}, Client: &connectors.Client{}}
	s := Service{Box: box, Pool: pool, Store: store, PublicURL: "https://hooks.example"}
	var ws, id string
	if err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `INSERT INTO workspaces(name,slug) VALUES('Hooks','hooks-'||gen_random_uuid()) RETURNING id`).Scan(&ws); err != nil {
			return err
		}
		i, err := store.Insert(ctx, tx, ws, p.Definition().ID, connectors.AuthAPIKey, "Example webhook",
			connectors.Creds{"api_key": "test_not_a_real_hook_key"}, connectors.Account{}, "")
		if err != nil {
			return err
		}
		id = i.ID
		return s.SetUp(ctx, tx, ws, id)
	}); err != nil {
		t.Fatal(err)
	}
	var j jobs.Job
	j.WorkspaceID = &ws
	if err := pool.QueryRow(ctx, `SELECT id,payload FROM jobs WHERE workspace_id=$1 AND kind=$2`, ws, JobRegister).Scan(&j.ID, &j.Payload); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- s.registerJob(ctx, j) }()
	select {
	case <-p.started:
	case <-ctx.Done():
		t.Fatal("registration did not reach the provider")
	}
	// Uninstall retires an address with no returned IDs yet.
	if _, err := pool.Exec(ctx, `DELETE FROM connection_hooks WHERE workspace_id=$1 AND integration_id=$2`, ws, id); err != nil {
		t.Fatal(err)
	}
	close(p.release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var b []byte
	if err := pool.QueryRow(ctx, `SELECT payload FROM jobs WHERE workspace_id=$1 AND kind=$2`, ws, plugins.HookCleanupJob).Scan(&b); err != nil {
		t.Fatal(err)
	}
	var cleanup plugins.HookCleanup
	if err := json.Unmarshal(b, &cleanup); err != nil {
		t.Fatal(err)
	}
	if cleanup.Digest != p.PluginVersion() || cleanup.Integration != id || len(cleanup.RemoteIDs) != 1 || cleanup.RemoteIDs[0] != "example-remote-hook" {
		t.Fatalf("teardown lost the registering version or its subscription: %+v", cleanup)
	}
	creds, err := cleanup.OpenCredentials(box, ws)
	if err != nil || creds["api_key"] != "test_not_a_real_hook_key" {
		t.Fatal("cleanup could not use the registering account's credentials")
	}
	if _, err := cleanup.OpenCredentials(box, "other"); err == nil {
		t.Fatal("cleanup credentials were not bound to the workspace")
	}
}
