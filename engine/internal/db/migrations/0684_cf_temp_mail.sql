-- A CF Temp Mail key covers an entire Worker. Record the explicit grant to
-- import ONE envelope address into ONE brand. Never infer it from an email's
-- To header, a workspace fallback, or the current assignment of a mailbox.
CREATE TABLE cf_temp_mail_sync (
    mailbox_id uuid PRIMARY KEY REFERENCES mailboxes(id) ON DELETE CASCADE,
    integration_id uuid NOT NULL REFERENCES integrations(id) ON DELETE RESTRICT,
    brand_id uuid NOT NULL REFERENCES brands(id) ON DELETE CASCADE,
    recipient text NOT NULL,
    origin text NOT NULL,
    next_page int NOT NULL DEFAULT 2 CHECK (next_page >= 2)
);
-- Never turn an opted-in receive-only mailbox into a sender or move its grant
-- via a generic mailbox import/update. Delete and explicitly bind anew.
CREATE FUNCTION outflare_cf_temp_mail_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.source = 'cf_temp_mail' AND
       (OLD.workspace_id, OLD.email, OLD.brand_id, OLD.source, OLD.integration_id, OLD.purpose, OLD.has_login)
       IS DISTINCT FROM
       (NEW.workspace_id, NEW.email, NEW.brand_id, NEW.source, NEW.integration_id, NEW.purpose, NEW.has_login)
    THEN RAISE EXCEPTION 'Remove the CF Temp Mail recipient before changing its identity'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER cf_temp_mail_identity BEFORE UPDATE OF workspace_id,email,brand_id,source,integration_id,purpose,has_login ON mailboxes
    FOR EACH ROW EXECUTE FUNCTION outflare_cf_temp_mail_identity();
