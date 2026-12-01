-- These connector methods work on the whole sign-in. In a multi-brand
-- workspace only an explicit owner or an explicitly shared connection can
-- use them. Older rows with a brand list were shared before kind existed.
CREATE OR REPLACE FUNCTION integration_serves_assigned_brand(i integrations, brand uuid) RETURNS boolean
LANGUAGE sql STABLE AS $$
    SELECT brand IS NOT NULL AND COALESCE(integration_serves(i, brand), false)
      AND (i.brand_id IS NOT NULL OR i.brand_kind IS NOT DISTINCT FROM 'shared'
        OR (i.brand_kind IS NULL AND cardinality(i.brand_ids) > 0)
        OR (SELECT count(*) = 1 AND count(*) FILTER (WHERE b.id = brand) = 1
            FROM brands b WHERE b.workspace_id = i.workspace_id AND b.status = 'active'))
$$;

-- The account authorized to run a generation and the package that made a
-- remote subscription stay pinned across later connection changes.
ALTER TABLE brand_generations ADD COLUMN provider_account_id text;
ALTER TABLE connection_hooks ADD COLUMN plugin_digest text;

-- Cursor recovery rebuilds the ledger from the start of this owner's sync.
ALTER TABLE payment_syncs ADD COLUMN ledger_from timestamptz;
ALTER TABLE payment_syncs ADD COLUMN recovering boolean NOT NULL DEFAULT false;

-- Keep a merchant's existing namespace after disconnecting it. This table
-- maps provider account identities to opaque keys and holds no customer data.
CREATE TABLE connector_payment_accounts (
    workspace_id uuid NOT NULL REFERENCES workspaces (id) ON DELETE CASCADE,
    connector text NOT NULL,
    account_key bytea NOT NULL,
    namespace_id uuid NOT NULL,
    PRIMARY KEY (workspace_id, connector, account_key)
);

INSERT INTO connector_payment_accounts (workspace_id, connector, account_key, namespace_id)
SELECT i.workspace_id, i.connector, sha256(convert_to(i.account->>'id','UTF8')), i.id
FROM integrations i JOIN payment_syncs p ON p.workspace_id=i.workspace_id AND p.integration_id=i.id
WHERE left(i.connector,7)='plugin_' AND COALESCE(i.account->>'id','')<>''
ORDER BY i.created_at,i.id
ON CONFLICT DO NOTHING;

-- Plugin transaction IDs have a UUID namespace before the provider's own
-- ID. First-party callers may still identify a transaction by that raw ID.
CREATE FUNCTION plugin_payment_reference(source text, source_id text, reference text) RETURNS boolean
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT left(source,7)='plugin_' AND reference<>'' AND substring(source_id FROM 37) IN
        (':id:' || reference, ':sha256:' || encode(sha256(convert_to(reference,'UTF8')),'hex'))
$$;
