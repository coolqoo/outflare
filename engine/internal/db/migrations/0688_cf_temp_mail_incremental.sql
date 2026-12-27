-- Follow modern Worker keyset cursors; the obsolete next_page is unused.
-- NULL since means a full sweep: pre-upgrade timestamps can be sender dates.
ALTER TABLE cf_temp_mail_sync
    ADD COLUMN scan_since timestamptz,
    ADD COLUMN scan_cursor text NOT NULL DEFAULT '',
    ADD COLUMN scan_started_at timestamptz,
    ADD COLUMN sync_revision bigint NOT NULL DEFAULT 0;

-- A replacement secret at the same origin may select a different Worker DB.
-- Revisit its history rather than inheriting another DB's cursor/watermark.
CREATE FUNCTION outflare_cf_temp_mail_reset_scan() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    UPDATE cf_temp_mail_sync
    SET scan_since=NULL, scan_cursor='', scan_started_at=NULL, sync_revision=sync_revision+1
    WHERE integration_id=NEW.id;
    RETURN NEW;
END $$;
CREATE TRIGGER cf_temp_mail_reset_scan AFTER UPDATE OF credentials ON integrations
    FOR EACH ROW WHEN (
        OLD.connector='cf_temp_mail' AND NEW.connector='cf_temp_mail'
        AND OLD.credentials IS DISTINCT FROM NEW.credentials
    )
    EXECUTE FUNCTION outflare_cf_temp_mail_reset_scan();
