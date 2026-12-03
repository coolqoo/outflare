-- Packages are immutable. Installations retain the selected version after
-- removal so a workspace can recover its integrations and their history.
CREATE TABLE connector_plugin_packages (
    workspace_id uuid NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    digest text NOT NULL,
    connector text NOT NULL,
    version text NOT NULL,
    metadata jsonb NOT NULL,
    artifact bytea NOT NULL,
    trusted boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace_id, digest),
    UNIQUE (workspace_id, connector, version)
);

CREATE TABLE connector_plugins (
    workspace_id uuid NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    connector text NOT NULL,
    digest text NOT NULL,
    status text NOT NULL CHECK (status IN ('enabled', 'disabled', 'removed')),
    generation bigint NOT NULL DEFAULT 1,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace_id, connector),
    FOREIGN KEY (workspace_id, digest) REFERENCES connector_plugin_packages(workspace_id, digest) ON DELETE CASCADE
);

CREATE TABLE connector_plugin_downloads (
    id uuid NOT NULL DEFAULT gen_random_uuid(),
    workspace_id uuid NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    status text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'ready', 'failed')),
    digest text,
    error_code text,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace_id, id),
    FOREIGN KEY (workspace_id, digest) REFERENCES connector_plugin_packages(workspace_id, digest)
);

-- A waiting job keeps its attempt budget and idempotency key.
ALTER TABLE jobs ADD COLUMN paused_connector text;

CREATE TABLE connector_plugin_runs (
    id uuid NOT NULL DEFAULT gen_random_uuid(),
    workspace_id uuid NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    brand_id uuid NOT NULL REFERENCES brands(id) ON DELETE CASCADE,
    integration_id uuid REFERENCES integrations(id) ON DELETE SET NULL,
    connector text NOT NULL,
    digest text NOT NULL,
    operation text NOT NULL,
    status text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'succeeded', 'failed')),
    input jsonb NOT NULL,
    result jsonb,
    error_code text,
    created_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    PRIMARY KEY(workspace_id, brand_id, id)
);

CREATE INDEX connector_plugin_runs_recent ON connector_plugin_runs(workspace_id, brand_id, created_at DESC, id DESC);

CREATE VIEW query.connector_plugin_runs WITH (security_barrier) AS
SELECT x.id, x.brand_id, x.integration_id, x.connector, x.digest,
       x.operation, x.status, x.input, x.result, x.error_code, x.created_at, x.finished_at
FROM connector_plugin_runs x
JOIN query_scopes s ON s.pid = pg_backend_pid() AND x.workspace_id = s.workspace_id
WHERE 'integrations.read' = ANY(s.scopes)
  AND (s.brands IS NULL OR x.brand_id = ANY(s.brands))
  AND (s.brand IS NULL OR x.brand_id = s.brand);
ALTER TABLE jobs ADD COLUMN paused_connector_digest text;

-- Last verified release list, shared by the workspace's plugin store.
CREATE TABLE connector_plugin_catalogs (
    workspace_id uuid PRIMARY KEY REFERENCES workspaces(id) ON DELETE CASCADE,
    entries jsonb NOT NULL,
    source text NOT NULL,
    refreshed_at timestamptz NOT NULL DEFAULT now()
);

-- Retire the local address at uninstall, but keep its subscription IDs until
-- the pinned cleanup job confirms their removal at the provider.
ALTER TABLE connection_hooks ADD COLUMN cleanup_job_id bigint;
CREATE UNIQUE INDEX connection_hooks_cleanup_job ON connection_hooks(cleanup_job_id) WHERE cleanup_job_id IS NOT NULL;

-- Keep connection-scoped provider IDs separate from legacy source-wide IDs.
ALTER TABLE meetings ADD COLUMN connection_external_id text;
ALTER TABLE deals ADD COLUMN connection_external_id text;

CREATE UNIQUE INDEX meetings_connection_external_idx ON meetings(workspace_id, integration_id, connection_external_id)
    WHERE connection_external_id IS NOT NULL;
CREATE UNIQUE INDEX deals_connection_external_idx ON deals(workspace_id, integration_id, connection_external_id)
    WHERE connection_external_id IS NOT NULL;

-- These connector methods work on the whole sign-in. In a multi-brand
-- workspace only an explicit owner or an explicitly shared connection can
-- use them. Older rows with a brand list were shared before kind existed.
CREATE FUNCTION integration_serves_assigned_brand(i integrations, brand uuid) RETURNS boolean
LANGUAGE sql STABLE AS $$
    SELECT brand IS NOT NULL AND COALESCE(integration_serves(i, brand), false)
      AND (i.brand_id IS NOT NULL OR i.brand_kind IS NOT DISTINCT FROM 'shared'
        OR (i.brand_kind IS NULL AND cardinality(i.brand_ids) > 0)
        OR (SELECT count(*) = 1 AND count(*) FILTER (WHERE b.id = brand) = 1
            FROM brands b WHERE b.workspace_id = i.workspace_id AND b.status = 'active'))
$$;

-- Payments from a connection without individual account allocation belong
-- to one brand. A multi-brand workspace must identify that owner.
CREATE FUNCTION payment_connection_brand(i integrations) RETURNS uuid
LANGUAGE sql STABLE AS $$
    SELECT b.id FROM brands b
    WHERE b.workspace_id = i.workspace_id AND b.status = 'active'
      AND b.id = COALESCE(i.brand_id,
          CASE WHEN cardinality(i.brand_ids) = 1 THEN i.brand_ids[1] END,
          CASE WHEN cardinality(i.brand_ids) = 0 THEN (
              SELECT min(x.id::text)::uuid FROM brands x
              WHERE x.workspace_id = i.workspace_id AND x.status = 'active' HAVING count(*) = 1
          ) END)
$$;

-- Replace the stricter checks with supersets that accept the longest
-- connector ID (plugin_ plus 32 characters, two underscores and 32 characters).
ALTER TABLE ai_calls
    DROP CONSTRAINT ai_calls_provider_check,
    ADD CONSTRAINT ai_calls_provider_check CHECK (length(provider) <= 73);
ALTER TABLE transactions
    DROP CONSTRAINT transactions_source_check,
    ADD CONSTRAINT transactions_source_check CHECK (source ~ '^[a-z][a-z0-9_.-]{0,72}$');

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

ALTER TABLE payment_syncs ADD COLUMN merchant_namespace uuid;
UPDATE payment_syncs p SET ledger_from=i.created_at FROM integrations i
WHERE i.workspace_id=p.workspace_id AND i.id=p.integration_id;
CREATE UNIQUE INDEX connector_payment_accounts_namespace_idx
    ON connector_payment_accounts (workspace_id, connector, namespace_id);

-- Older plugin events retained the provider's raw ID and put the merchant
-- namespace in their message ID. Both forms resolve to the same ledger key.
CREATE FUNCTION plugin_billing_key(merchant text, external_id text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT CASE WHEN external_id='' THEN NULL
        WHEN octet_length(merchant || ':id:' || external_id)<=200 THEN merchant || ':id:' || external_id
        ELSE merchant || ':sha256:' || encode(sha256(convert_to(external_id,'UTF8')),'hex')
    END
$$;

CREATE FUNCTION billing_event_payment_key(e customer_events) RETURNS text
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE WHEN left(e.source,7)='plugin_' AND split_part(e.message_id,':',1)=e.source
        AND split_part(e.message_id,':',2)=CASE e.name WHEN 'payment.succeeded' THEN 'charge' WHEN 'payment.refunded' THEN 'refund' END
        AND split_part(e.message_id,':',3)=e.brand_id::text
        AND split_part(e.message_id,':',4) ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
        THEN COALESCE(NULLIF(e.properties->>'payment_source_id',''),
            plugin_billing_key(split_part(e.message_id,':',4),e.properties->>'payment_id'))
        ELSE NULLIF(e.properties->>'payment_id','')
    END
$$;

CREATE FUNCTION billing_event_payment_matches(e customer_events, p transactions) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
    SELECT p.source_id=billing_event_payment_key(e)
$$;

-- Keep the external subscription ID in API responses. Use a merchant-local
-- storage key so replacing a connection's key cannot overwrite another
-- merchant's subscriptions. The existing constraint still serves native writers.
ALTER TABLE payment_subscriptions ADD COLUMN connection_provider_id text;

-- A plugin connector ID can be longer than a built-in billing source.
ALTER TABLE partner_programs
    DROP CONSTRAINT partner_programs_sales_source_check,
    ADD CONSTRAINT partner_programs_sales_source_check CHECK (
        sales_source ~ '^[a-z0-9_]{0,40}$'
        OR sales_source ~ '^plugin_[a-z][a-z0-9_]{1,31}__[a-z][a-z0-9_]{1,31}$'
    );

-- A merchant can issue a payment and a refund under the same local ID.
-- Give refunds their own ledger keys.
CREATE FUNCTION plugin_refund_key(source_id text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT CASE WHEN left(source_id,36) ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' THEN
        left(source_id,36) || regexp_replace(regexp_replace(substring(source_id FROM 37),
            '^:id:', ':rf:'), '^:sha256:', ':rf256:')
        ELSE source_id END
$$;

CREATE FUNCTION plugin_payment_reference(source text, source_id text, reference text) RETURNS boolean
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT left(source,7)='plugin_' AND reference<>'' AND substring(source_id FROM 37) IN
        (':id:' || reference, ':rf:' || reference, ':sha256:' || encode(sha256(convert_to(reference,'UTF8')),'hex'),
         ':rf256:' || encode(sha256(convert_to(reference,'UTF8')),'hex'))
$$;

CREATE FUNCTION plugin_payment_namespace(id text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT CASE WHEN id ~* '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}:(id|sha256):.+' THEN split_part(id,':',1) END
$$;

-- A configured account can issue the raw ID until a charge has identified
-- its buyer and currency. Keep observed merchant IDs after disconnection.
CREATE FUNCTION plugin_payment_namespaces(w uuid, b uuid, buyer uuid, cur text, raw text) RETURNS SETOF text
LANGUAGE sql STABLE AS $$
    WITH seen AS (
        SELECT plugin_payment_namespace(t.source_id) AS namespace, t.record_id, t.currency
        FROM transactions t WHERE t.workspace_id=w AND t.brand_id=b AND t.kind='payment'
          AND plugin_payment_reference(t.source,t.source_id,raw)
        UNION
        SELECT plugin_payment_namespace(substring(c FROM strpos(c,':')+1)), t.record_id, t.currency
        FROM transactions t CROSS JOIN LATERAL unnest(t.copies) c
        WHERE t.workspace_id=w AND t.brand_id=b AND t.kind='payment' AND t.source_id=raw
          AND starts_with(c,'plugin_')
        UNION
        SELECT plugin_payment_namespace(billing_event_payment_key(e)), e.record_id, upper(e.properties->>'currency')
        FROM customer_events e WHERE e.workspace_id=w AND e.brand_id=b AND e.name='payment.succeeded'
          AND left(e.source,7)='plugin_' AND e.properties->>'payment_id'=raw
    ), configured AS (
        SELECT COALESCE(a.namespace_id::text,i.id::text) AS namespace
        FROM integrations i
        JOIN connector_plugins p ON p.workspace_id=i.workspace_id AND p.connector=i.connector AND p.status<>'removed'
        JOIN connector_plugin_packages pkg ON pkg.workspace_id=p.workspace_id AND pkg.digest=p.digest
        LEFT JOIN connector_payment_accounts a ON a.workspace_id=i.workspace_id AND a.connector=i.connector
          AND a.account_key=sha256(convert_to(i.account->>'id','UTF8'))
        WHERE i.workspace_id=w AND payment_connection_brand(i)=b AND pkg.metadata->'capabilities' ? 'payments.read'
    )
    SELECT s.namespace FROM seen s WHERE s.namespace IS NOT NULL
      AND (buyer IS NULL OR s.record_id IS NULL OR s.record_id=buyer) AND (cur='' OR s.currency IS NULL OR s.currency=cur)
    UNION
    SELECT c.namespace FROM configured c WHERE NOT EXISTS (SELECT 1 FROM seen s WHERE s.namespace=c.namespace
      AND ((buyer IS NOT NULL AND s.record_id IS NOT NULL AND s.record_id<>buyer) OR (cur<>'' AND s.currency<>cur)))
$$;

-- Keep exact payment keys. For an unscoped refund reported outside a
-- plugin, accept a raw reference only when it names one merchant payment
-- for the buyer and brand. The event also covers historical backfill.
CREATE FUNCTION billing_refund_payment_key(f customer_events, b uuid) RETURNS text
LANGUAGE sql STABLE AS $$
    WITH reference AS (SELECT billing_event_payment_key(f) AS key)
    SELECT CASE WHEN reference.key IS NULL OR left(f.source,7)='plugin_' THEN reference.key
        ELSE COALESCE((
            SELECT min(billing_event_payment_key(o))
            FROM customer_events o
            WHERE o.workspace_id=f.workspace_id AND o.brand_id=b AND o.name='payment.succeeded'
              AND left(o.source,7)='plugin_' AND o.properties->>'payment_id'=reference.key
              AND (f.record_id IS NULL OR f.record_id=o.record_id)
            HAVING count(DISTINCT billing_event_payment_key(o))=1
                AND NOT EXISTS (SELECT 1 FROM customer_events exact
                    WHERE exact.workspace_id=f.workspace_id AND exact.name='payment.succeeded'
                      AND COALESCE(exact.brand_id,outflare_first_brand(exact.workspace_id)) IS NOT DISTINCT FROM b
                      AND billing_event_payment_key(exact)=reference.key)
                AND NOT EXISTS (SELECT 1 FROM transactions exact
                    WHERE exact.workspace_id=f.workspace_id AND exact.brand_id=b AND exact.kind='payment'
                      AND exact.source_id=reference.key)
        ), reference.key) END
    FROM reference
$$;
