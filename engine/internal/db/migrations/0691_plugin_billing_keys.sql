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

CREATE OR REPLACE FUNCTION billing_event_payment_matches(e customer_events, p transactions) RETURNS boolean
LANGUAGE sql IMMUTABLE AS $$
    SELECT p.source_id=billing_event_payment_key(e)
$$;

-- Keep the external subscription ID in API responses. Use a merchant-local
-- storage key so replacing a connection's key cannot overwrite another
-- merchant's subscriptions. The existing constraint still serves native writers.
ALTER TABLE payment_subscriptions ADD COLUMN connection_provider_id text;

WITH existing AS (
    SELECT s.id,s.workspace_id,s.brand_id,COALESCE(owned.merchant,sync.merchant_namespace::text,s.integration_id::text) AS merchant
    FROM payment_subscriptions s
    LEFT JOIN payment_syncs sync ON sync.workspace_id=s.workspace_id AND sync.integration_id=s.integration_id
    LEFT JOIN LATERAL (
        SELECT a.namespace_id::text AS merchant FROM connector_payment_accounts a
        JOIN record_identities r ON r.workspace_id=a.workspace_id AND r.brand_id=s.brand_id AND r.record_id=s.record_id
          AND r.namespace='payment.' || replace(a.namespace_id::text,'-','') || '.customer' AND r.value=s.customer_id
        WHERE a.workspace_id=s.workspace_id AND a.connector=s.provider
        ORDER BY (a.namespace_id=sync.merchant_namespace) DESC NULLS LAST,a.namespace_id LIMIT 1
    ) owned ON true
    WHERE left(s.provider,7)='plugin_' AND s.integration_id IS NOT NULL AND s.provider_id<>''
)
UPDATE payment_subscriptions s SET connection_provider_id=s.provider_id,provider_id=plugin_billing_key(e.merchant,s.provider_id)
FROM existing e WHERE s.workspace_id=e.workspace_id AND s.brand_id IS NOT DISTINCT FROM e.brand_id AND s.id=e.id;
