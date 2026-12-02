-- A merchant can issue a payment and a refund under the same local ID.
-- Give refunds their own ledger keys, including entries in Recently deleted.
CREATE FUNCTION plugin_refund_key(source_id text) RETURNS text
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT CASE WHEN left(source_id,36) ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$' THEN
        left(source_id,36) || regexp_replace(regexp_replace(substring(source_id FROM 37),
            '^:id:', ':rf:'), '^:sha256:', ':rf256:')
        ELSE source_id END
$$;

UPDATE transactions SET source_id=plugin_refund_key(source_id)
WHERE left(source,7)='plugin_' AND kind IN ('refund','chargeback')
    AND plugin_refund_key(source_id)<>source_id;

UPDATE deleted_rows SET data=jsonb_set(data,'{source_id}',to_jsonb(plugin_refund_key(data->>'source_id')))
WHERE source_table='transactions' AND left(data->>'source',7)='plugin_' AND data->>'kind' IN ('refund','chargeback')
    AND plugin_refund_key(data->>'source_id')<>data->>'source_id';

CREATE OR REPLACE FUNCTION plugin_payment_reference(source text, source_id text, reference text) RETURNS boolean
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT left(source,7)='plugin_' AND reference<>'' AND substring(source_id FROM 37) IN
        (':id:' || reference, ':rf:' || reference, ':sha256:' || encode(sha256(convert_to(reference,'UTF8')),'hex'),
         ':rf256:' || encode(sha256(convert_to(reference,'UTF8')),'hex'))
$$;
