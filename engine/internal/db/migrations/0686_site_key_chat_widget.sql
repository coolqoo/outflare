-- Support chat widget, loaded by the website script. A site key with
-- chat_widget on tells its script to load the brand's matching enabled
-- chat widget, so the site needs no separate chat embed snippet. Off
-- until someone turns it on.
ALTER TABLE site_keys ADD COLUMN chat_widget boolean NOT NULL DEFAULT false;
