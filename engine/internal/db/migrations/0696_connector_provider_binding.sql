-- A registration, queued job or cached response must not follow an integration
-- onto a different upstream account. Constant defaults do not rewrite the table.
ALTER TABLE integrations ADD COLUMN provider_generation bigint NOT NULL DEFAULT 1;
ALTER TABLE connection_hooks ADD COLUMN plugin_owner_generation bigint;
ALTER TABLE connection_hooks ADD COLUMN plugin_owner_credentials bytea;

-- Daily call suppression is also scoped; a stale A job must not block B.
ALTER TABLE site_visitors ADD COLUMN reveal_provider_integration uuid;
ALTER TABLE site_visitors ADD COLUMN reveal_provider_generation bigint;

CREATE FUNCTION outflare_plugin_provider_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NULLIF(btrim(NEW.account->>'id'),'') IS DISTINCT FROM NULLIF(btrim(OLD.account->>'id'),'')
       OR (NULLIF(btrim(NEW.account->>'id'),'') IS NULL AND NEW.credentials IS DISTINCT FROM OLD.credentials) THEN
        NEW.provider_generation := OLD.provider_generation + 1;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER plugin_provider_changed BEFORE UPDATE OF credentials,account ON integrations
    FOR EACH ROW WHEN (left(OLD.connector,7)='plugin_') EXECUTE FUNCTION outflare_plugin_provider_changed();
-- Existing subscriptions carry no trustworthy registration identity. Do not
-- stamp them with today's account, or treat a pre-upgrade teardown snapshot
-- as registration evidence. Such cleanups need manual provider-side removal.
