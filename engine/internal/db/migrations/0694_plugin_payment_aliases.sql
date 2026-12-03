-- A plugin can match an earlier report with different amounts when its
-- account is the only one for this provider and brand. Connections to the
-- same account share a namespace, even before their first sync.
CREATE FUNCTION plugin_payment_single_merchant(w uuid, b uuid, provider text, scoped_id text) RETURNS boolean
LANGUAGE sql STABLE AS $$
    SELECT NOT EXISTS (
        SELECT 1 FROM integrations i
        LEFT JOIN connector_payment_accounts a ON a.workspace_id=i.workspace_id AND a.connector=i.connector
          AND a.account_key=sha256(convert_to(i.account->>'id','UTF8'))
        WHERE i.workspace_id=w AND i.connector=provider AND payment_connection_brand(i)=b
          AND COALESCE(a.namespace_id::text,i.id::text)<>split_part(scoped_id,':',1)
    )
$$;

-- Keep exact payment keys. For an unscoped refund reported outside a
-- plugin, accept a raw reference only when it names one merchant payment
-- for the buyer and brand. The event also covers historical backfill.
CREATE FUNCTION billing_refund_payment_key(f customer_events, b uuid) RETURNS text
LANGUAGE sql STABLE AS $$
    WITH reference AS (SELECT billing_event_payment_key(f) AS key)
    SELECT CASE WHEN reference.key IS NULL OR left(f.source,7)='plugin_' THEN reference.key
        ELSE COALESCE((
            SELECT min(billing_event_payment_key(o))
            FROM customer_events o
            WHERE o.workspace_id=f.workspace_id AND o.brand_id=b AND o.name='payment.succeeded'
              AND left(o.source,7)='plugin_' AND o.properties->>'payment_id'=reference.key
              AND (f.record_id IS NULL OR f.record_id=o.record_id)
            HAVING count(DISTINCT billing_event_payment_key(o))=1
                AND NOT EXISTS (SELECT 1 FROM customer_events exact
                    WHERE exact.workspace_id=f.workspace_id AND exact.name='payment.succeeded'
                      AND COALESCE(exact.brand_id,outflare_first_brand(exact.workspace_id)) IS NOT DISTINCT FROM b
                      AND billing_event_payment_key(exact)=reference.key)
                AND NOT EXISTS (SELECT 1 FROM transactions exact
                    WHERE exact.workspace_id=f.workspace_id AND exact.brand_id=b AND exact.kind='payment'
                      AND exact.source_id=reference.key)
        ), reference.key) END
    FROM reference
$$;
