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

-- Allow model spend to use the longest
-- connector ID (plugin_ plus 32 characters, two underscores and 32 characters).
ALTER TABLE ai_calls
    DROP CONSTRAINT ai_calls_provider_check,
    ADD CONSTRAINT ai_calls_provider_check CHECK (length(provider) <= 73);

-- The account authorized to run a generation and the package that made a
-- remote subscription stay pinned across later connection changes.
ALTER TABLE brand_generations ADD COLUMN provider_account_id text;
ALTER TABLE connection_hooks ADD COLUMN plugin_digest text;

-- Social metrics plugins may read posts on any supported account channel.
ALTER TABLE social_posts
    DROP CONSTRAINT social_posts_channel_check,
    ADD CONSTRAINT social_posts_channel_check CHECK (channel IN (
        'x', 'linkedin', 'youtube', 'instagram', 'tiktok', 'facebook', 'reddit', 'github', 'discord',
        'bluesky', 'threads', 'mastodon', 'dev_to', 'docker_hub'));
