-- A read binding never grants write access. Only a human workspace administrator
-- may opt an exact Support address in. Outbound jobs recheck this view at dispatch.
ALTER TABLE cf_temp_mail_sync ADD COLUMN send_enabled boolean NOT NULL DEFAULT false,
    ADD COLUMN send_grant_id uuid,
    ADD CONSTRAINT cf_temp_mail_send_grant_consistency CHECK (send_enabled = (send_grant_id IS NOT NULL));

-- Each new human authorization has its own identity. A queued message pins
-- that identity, so disabling/reconnecting and granting again cannot replay
-- an earlier submission against a different Worker database or credential.
CREATE FUNCTION outflare_cf_temp_mail_sender_generation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT NEW.send_enabled THEN
        NEW.send_grant_id := NULL;
    ELSIF TG_OP='UPDATE' AND OLD.send_enabled THEN
        NEW.send_grant_id := OLD.send_grant_id;
    ELSE
        NEW.send_grant_id := gen_random_uuid();
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER cf_temp_mail_sender_generation BEFORE INSERT OR UPDATE OF send_enabled,send_grant_id ON cf_temp_mail_sync
    FOR EACH ROW EXECUTE FUNCTION outflare_cf_temp_mail_sender_generation();

CREATE VIEW cf_temp_mail_active_senders AS
SELECT v.mailbox_id,v.integration_id,v.brand_id,v.recipient,v.origin,m.workspace_id,b.send_grant_id AS grant_id
FROM cf_temp_mail_active_bindings v
JOIN cf_temp_mail_sync b ON b.mailbox_id=v.mailbox_id AND b.send_enabled
JOIN mailboxes m ON m.id=v.mailbox_id AND m.purpose='support'
JOIN workspaces w ON w.id=m.workspace_id AND NOT w.test;

-- Moving back into Support never resurrects an old grant. Unbinding the
-- address already cascades to its grant in cf_temp_mail_sync.
CREATE FUNCTION outflare_cf_temp_mail_revoke_purpose() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE cf_temp_mail_sync SET send_enabled=false WHERE mailbox_id=NEW.id AND send_enabled;
    RETURN NEW;
END $$;
CREATE TRIGGER cf_temp_mail_revoke_purpose AFTER UPDATE OF purpose ON mailboxes
    FOR EACH ROW WHEN (OLD.source='cf_temp_mail' AND OLD.purpose='support' AND NEW.purpose<>'support')
    EXECUTE FUNCTION outflare_cf_temp_mail_revoke_purpose();

-- Credentials are sealed: any reconnect with replacement credentials needs a
-- fresh opt-in for this Worker, regardless of whether it uses the same origin.
-- A brand removed from a shared connection must also opt in if later re-added.
CREATE FUNCTION outflare_cf_temp_mail_revoke_connection() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE cf_temp_mail_sync b SET send_enabled=false
    WHERE b.integration_id=NEW.id AND b.send_enabled AND (
      OLD.credentials IS DISTINCT FROM NEW.credentials
      OR NEW.brand_kind='split' OR NOT (NEW.brand_id IS NOT DISTINCT FROM b.brand_id OR NEW.brand_kind IS NOT DISTINCT FROM 'shared')
      OR integration_serves(NEW,b.brand_id) IS NOT TRUE);
    RETURN NEW;
END $$;
CREATE TRIGGER cf_temp_mail_revoke_connection AFTER UPDATE OF credentials,brand_id,brand_kind,brand_ids ON integrations
    FOR EACH ROW WHEN (OLD.connector='cf_temp_mail')
    EXECUTE FUNCTION outflare_cf_temp_mail_revoke_connection();

-- One local Support conversation per caller-generated idempotency key; its
-- fingerprint distinguishes an exact replay from a changed recipient or body.
ALTER TABLE support_conversations ADD COLUMN cf_compose_request_id uuid, ADD COLUMN cf_compose_fingerprint text;

-- Historical receive-only imports kept the displayed From but did not retain
-- the Worker's resolved reply destination. Do not backfill it from From.
ALTER TABLE support_conversations ADD COLUMN cf_reply_address_known boolean NOT NULL DEFAULT false;
CREATE UNIQUE INDEX support_cf_compose_request ON support_conversations(workspace_id,brand_id,cf_compose_request_id)
    WHERE cf_compose_request_id IS NOT NULL;

-- An ambiguous provider outcome must not invite an automatic second send.
ALTER TABLE support_messages DROP CONSTRAINT support_messages_status_check,
    ADD CONSTRAINT support_messages_status_check CHECK (status IN ('received','sending','sent','failed','saved','unknown'));

-- A widget's prior boolean alone does not identify which email was verified.
-- No historical backfill: only a fresh site-signed proof for this specific
-- contact allows a private Worker email to join a visitor-visible chat.
ALTER TABLE support_conversations ADD COLUMN verified_contact_email text;

-- Commit this flag before attempting the Worker request, separately from the
-- eventual receipt. Recovering an interrupted send must not turn a revoked
-- grant or new block into a definitive "not sent".
ALTER TABLE support_messages ADD COLUMN cf_send_attempted boolean NOT NULL DEFAULT false;
