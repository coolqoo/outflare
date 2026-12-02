-- Cursors are local to the merchant behind a payment connection.
ALTER TABLE payment_syncs ADD COLUMN merchant_namespace uuid;

UPDATE payment_syncs p SET merchant_namespace = COALESCE(a.namespace_id,i.id)
FROM integrations i LEFT JOIN connector_payment_accounts a ON a.workspace_id=i.workspace_id AND a.connector=i.connector
  AND a.account_key=sha256(convert_to(i.account->>'id','UTF8'))
WHERE i.workspace_id=p.workspace_id AND i.id=p.integration_id AND left(i.connector,7)='plugin_';

-- A connection that already changed accounts can have duplicate namespaces.
-- Isolate them before the next sync. A changed namespace starts a new scan.
WITH shared_namespaces AS (
    SELECT workspace_id,connector,account_key,
        row_number() OVER (PARTITION BY workspace_id,connector,namespace_id ORDER BY account_key) AS ordinal
    FROM connector_payment_accounts
)
UPDATE connector_payment_accounts a SET namespace_id=gen_random_uuid() FROM shared_namespaces s
WHERE a.workspace_id=s.workspace_id AND a.connector=s.connector AND a.account_key=s.account_key AND s.ordinal>1;

CREATE UNIQUE INDEX connector_payment_accounts_namespace_idx ON connector_payment_accounts (workspace_id,connector,namespace_id);

-- Older plugin events have the merchant namespace in their message id but
-- only the raw payment id in properties. New events carry the ledger id.
CREATE FUNCTION billing_event_payment_matches(e customer_events, p transactions) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
    SELECT CASE
        WHEN e.properties ? 'payment_source_id' THEN p.source_id=e.properties->>'payment_source_id'
        WHEN left(e.source,7)='plugin_' THEN e.source=p.source
            AND split_part(e.message_id,':',4)=split_part(p.source_id,':',1)
            AND plugin_payment_reference(p.source,p.source_id,e.properties->>'payment_id')
        ELSE p.source_id=e.properties->>'payment_id'
    END
$$;

-- A rotation queued by the previous worker kept the old subscription in
-- its job. Retain it on the hook until a worker or uninstall can remove it.
WITH rotations AS (
    SELECT DISTINCT ON (h.integration_id) h.workspace_id,h.integration_id,j.payload
    FROM connection_hooks h JOIN jobs j ON j.workspace_id=h.workspace_id AND j.payload->>'integration_id'=h.integration_id::text
    WHERE h.status='setting_up' AND h.cleanup_job_id IS NULL AND cardinality(h.remote_ids)=0
      AND j.kind='hooks.register' AND j.status IN ('queued','running')
      AND COALESCE(j.payload->>'old_digest','')<>'' AND jsonb_array_length(j.payload->'old')>0
    ORDER BY h.integration_id,j.id DESC
)
UPDATE connection_hooks h SET plugin_digest=r.payload->>'old_digest',
    remote_ids=ARRAY(SELECT jsonb_array_elements_text(r.payload->'old'))
FROM rotations r WHERE r.workspace_id=h.workspace_id AND r.integration_id=h.integration_id;
