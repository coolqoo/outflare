-- Eligible bindings, not Worker access by itself, grant a mailbox to one brand.
CREATE VIEW cf_temp_mail_active_bindings AS
SELECT b.mailbox_id,b.integration_id,b.brand_id,b.recipient,b.origin
FROM cf_temp_mail_sync b
JOIN mailboxes m ON m.id=b.mailbox_id AND m.integration_id=b.integration_id
 AND m.source='cf_temp_mail' AND m.status='active' AND NOT m.has_login AND m.brand_id=b.brand_id AND m.email=b.recipient
JOIN brands br ON br.id=b.brand_id AND br.workspace_id=m.workspace_id AND br.status='active'
JOIN integrations i ON i.id=b.integration_id AND i.workspace_id=m.workspace_id AND i.connector='cf_temp_mail'
 AND i.status='connected' AND (i.brand_kind IS DISTINCT FROM 'split' AND (i.brand_id=br.id OR i.brand_kind='shared')) AND integration_serves(i,b.brand_id);

-- Keep the Worker event identity across destination changes. Do not duplicate
-- body content, use Date as a cursor, or move an already imported sales row.
CREATE TABLE cf_temp_mail_support_seen (
    integration_id uuid NOT NULL REFERENCES integrations(id) ON DELETE CASCADE,
    external_id text NOT NULL,
    PRIMARY KEY (integration_id,external_id)
);
-- Also fence old regular-Inbox sync workers during a rolling upgrade.
CREATE FUNCTION outflare_cf_temp_mail_sales_destination() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF EXISTS (SELECT FROM mailboxes WHERE id=NEW.mailbox_id AND purpose='support')
       OR EXISTS (SELECT FROM cf_temp_mail_support_seen WHERE integration_id=NEW.integration_id AND external_id=NEW.external_id)
    THEN RETURN NULL; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER cf_temp_mail_sales_destination BEFORE INSERT ON inbound_messages
    FOR EACH ROW WHEN (NEW.source='cf_temp_mail') EXECUTE FUNCTION outflare_cf_temp_mail_sales_destination();

-- Allow an administrator to switch the destination, but never transfer the grant.
CREATE OR REPLACE FUNCTION outflare_cf_temp_mail_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.source = 'cf_temp_mail' AND
       (OLD.workspace_id, OLD.email, OLD.brand_id, OLD.source, OLD.integration_id, OLD.has_login)
       IS DISTINCT FROM
       (NEW.workspace_id, NEW.email, NEW.brand_id, NEW.source, NEW.integration_id, NEW.has_login)
    THEN RAISE EXCEPTION 'Remove the CF Temp Mail recipient before changing its identity'; END IF;
    RETURN NEW;
END $$;
