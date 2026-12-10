-- Forward-only convergence for databases which exercised the connector store
-- before the draft migrations were consolidated under the 0684 filename.
-- The runner records filenames, not contents. Retain all earlier package,
-- job, provider and payment history. Do not re-run any ledger backfills.
-- 0695 is intentionally after the last separately numbered draft (0694).
-- migration-safety: the two checks below only expand previously permitted values.
-- Last verified release list, shared by the workspace's plugin store.
CREATE TABLE IF NOT EXISTS connector_plugin_catalogs (
    workspace_id uuid PRIMARY KEY REFERENCES workspaces(id) ON DELETE CASCADE,
    entries jsonb NOT NULL,
    source text NOT NULL,
    refreshed_at timestamptz NOT NULL DEFAULT now()
);

-- Retire the local address at uninstall, but keep its subscription IDs until
-- the pinned cleanup job confirms their removal at the provider.
ALTER TABLE connection_hooks ADD COLUMN IF NOT EXISTS cleanup_job_id bigint;
CREATE UNIQUE INDEX IF NOT EXISTS connection_hooks_cleanup_job ON connection_hooks(cleanup_job_id) WHERE cleanup_job_id IS NOT NULL;

-- Keep connection-scoped provider IDs separate from legacy source-wide IDs.
ALTER TABLE meetings ADD COLUMN IF NOT EXISTS connection_external_id text;
ALTER TABLE deals ADD COLUMN IF NOT EXISTS connection_external_id text;

CREATE UNIQUE INDEX IF NOT EXISTS meetings_connection_external_idx ON meetings(workspace_id, integration_id, connection_external_id)
    WHERE connection_external_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS deals_connection_external_idx ON deals(workspace_id, integration_id, connection_external_id)
    WHERE connection_external_id IS NOT NULL;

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

-- Allow model spend to use the longest
-- connector ID (plugin_ plus 32 characters, two underscores and 32 characters).
ALTER TABLE ai_calls
    DROP CONSTRAINT ai_calls_provider_check,
    ADD CONSTRAINT ai_calls_provider_check CHECK (length(provider) <= 73);

-- The account authorized to run a generation and the package that made a
-- remote subscription stay pinned across later connection changes.
ALTER TABLE brand_generations ADD COLUMN IF NOT EXISTS provider_account_id text;
ALTER TABLE connection_hooks ADD COLUMN IF NOT EXISTS plugin_digest text;

-- Social metrics plugins may read posts on any supported account channel.
ALTER TABLE social_posts
    DROP CONSTRAINT social_posts_channel_check,
    ADD CONSTRAINT social_posts_channel_check CHECK (channel IN (
        'x', 'linkedin', 'youtube', 'instagram', 'tiktok', 'facebook', 'reddit', 'github', 'discord',
        'bluesky', 'threads', 'mastodon', 'dev_to', 'docker_hub'));

-- Older drafts supported billing packages. Preserve their exact packages,
-- credentials, connection IDs, jobs and history, but do not schedule work or
-- call any provider during the upgrade. A real status change invalidates
-- pending generation-based admin requests and leaves an audit record.
WITH quarantined AS (
    UPDATE connector_plugins i
       SET status='disabled', generation=generation+1, updated_at=now()
      FROM connector_plugin_packages p
     WHERE i.workspace_id=p.workspace_id AND i.digest=p.digest AND i.status='enabled'
       AND (p.metadata->>'category'='payments'
            OR p.metadata->'capabilities' ?| ARRAY['payments.read','promo_codes.write']
            OR p.metadata->'interfaces' ?| ARRAY['PaymentReader','PromoCodeWriter','ManagedPromoCodeWriter'])
    RETURNING i.workspace_id, i.connector, i.digest
)
INSERT INTO audit_events(workspace_id,actor_type,action,target_type,target_id,data)
SELECT workspace_id,'system','connector_plugin.disabled','connector_plugin',connector,
       jsonb_build_object('reason','unsupported_billing_plugin','digest',digest)
FROM quarantined;
