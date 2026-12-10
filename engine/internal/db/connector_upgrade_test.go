package db_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/outflareai/outflare/engine/internal/connectors/plugins"
)

// Model the pre-consolidation 0684 locally, without touching tables shared by
// other test processes. Both the oldest shape and a repeated forward pass
// must preserve packages, generation fences, and historical billing records.
func TestConnectorDraftUpgrade(t *testing.T) {
	ctx := t.Context()
	tx, err := testPool(t).Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	exec := func(q string, args ...any) {
		t.Helper()
		if _, err := tx.Exec(ctx, q, args...); err != nil {
			t.Fatal(err)
		}
	}
	schema := "upgrade_" + uuid.NewString()[:8]
	exec("CREATE SCHEMA " + schema + "; SET LOCAL search_path=" + schema + ",pg_catalog")
	exec(`CREATE TABLE workspaces(id uuid PRIMARY KEY);
	CREATE TABLE integrations(workspace_id uuid,brand_id uuid,brand_ids uuid[],brand_kind text);
	CREATE TABLE brands(id uuid,workspace_id uuid,status text);
	CREATE FUNCTION integration_serves(integrations,uuid) RETURNS boolean LANGUAGE sql AS 'SELECT true';
	CREATE TABLE connection_hooks(id bigint); CREATE TABLE meetings(workspace_id uuid,integration_id uuid);
	CREATE TABLE deals(workspace_id uuid,integration_id uuid); CREATE TABLE brand_generations(id uuid);
	CREATE TABLE ai_calls(provider text CONSTRAINT ai_calls_provider_check CHECK(length(provider)<=32));
	CREATE TABLE social_posts(channel text CONSTRAINT social_posts_channel_check CHECK(channel IN ('reddit','x','linkedin')));
	CREATE TABLE audit_events(workspace_id uuid,actor_type text,action text,target_type text,target_id text,data jsonb);
	CREATE TABLE connector_plugin_packages(workspace_id uuid,connector text,digest text,metadata jsonb,trusted boolean);
	CREATE TABLE connector_plugins(workspace_id uuid,connector text,digest text,status text,generation bigint,updated_at timestamptz);
	CREATE TABLE transactions(source_id text,amount bigint);
	INSERT INTO transactions VALUES('archived-receipt',8000);
	INSERT INTO social_posts VALUES('x'); INSERT INTO ai_calls VALUES('claude');`)
	ws := uuid.NewString()
	exec("INSERT INTO workspaces VALUES ($1)", ws)
	exec(`INSERT INTO connector_plugin_packages VALUES
	($1,'plugin_acme__billing','old','{"publisher":"acme","id":"billing","category":"custom","interfaces":["PaymentReader"]}',true),
	($1,'plugin_acme__model','kept','{"publisher":"acme","id":"model","category":"model","interfaces":["ChatModelProvider"]}',false)`, ws)
	exec(`INSERT INTO connector_plugins VALUES ($1,'plugin_acme__billing','old','enabled',7,now()),
	($1,'plugin_acme__model','kept','enabled',3,now())`, ws)
	m, err := migrationFiles.ReadFile("migrations/0695_connector_store_forward.sql")
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		exec(string(m))
		var ok bool
		err = tx.QueryRow(ctx, `SELECT
		 (SELECT status='disabled' AND generation=8 FROM connector_plugins WHERE digest='old')
		 AND (SELECT status='enabled' AND generation=3 FROM connector_plugins WHERE digest='kept')
		 AND (SELECT count(*)=2 FROM connector_plugin_packages)
		 AND (SELECT count(*)=1 FROM audit_events WHERE target_id='plugin_acme__billing')
		 AND (SELECT amount=8000 FROM transactions WHERE source_id='archived-receipt')`).Scan(&ok)
		if err != nil || !ok {
			t.Fatalf("upgrade changed history or active selections: %v %v", ok, err)
		}
	}
	exec("INSERT INTO social_posts VALUES ('youtube'); INSERT INTO ai_calls VALUES (repeat('a',73));")
	_, err = plugins.Change(ctx, tx, ws, "plugin_acme__billing", "old", "enabled", 8)
	if err == nil || !errors.Is(err, plugins.ErrInvalid) {
		t.Fatalf("billing archive re-enabled: %v", err)
	}
}
