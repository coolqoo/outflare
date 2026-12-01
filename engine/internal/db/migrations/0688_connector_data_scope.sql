-- A brand connection without an owner is unassigned in a multi-brand workspace.
-- Old single-brand connections can still use the only active brand.
CREATE FUNCTION integration_serves_assigned_brand(i integrations, brand uuid) RETURNS boolean
LANGUAGE sql STABLE AS $$
    SELECT brand IS NOT NULL
      AND integration_serves(i, brand)
      AND (i.brand_kind IS DISTINCT FROM 'brand' OR i.brand_id IS NOT NULL OR (
          SELECT count(*) = 1 AND count(*) FILTER (WHERE b.id = brand) = 1
          FROM brands b WHERE b.workspace_id = i.workspace_id AND b.status = 'active'
      ))
$$;

-- Payments from a connection without individual account allocation belong
-- to one brand. A multi-brand workspace must identify that owner.
CREATE FUNCTION payment_connection_brand(i integrations) RETURNS uuid
LANGUAGE sql STABLE AS $$
    SELECT b.id FROM brands b
    WHERE b.workspace_id = i.workspace_id AND b.status = 'active'
      AND b.id = COALESCE(i.brand_id,
          CASE WHEN cardinality(i.brand_ids) = 1 THEN i.brand_ids[1] END,
          CASE WHEN cardinality(i.brand_ids) = 0 THEN (
              SELECT min(x.id::text)::uuid FROM brands x
              WHERE x.workspace_id = i.workspace_id AND x.status = 'active' HAVING count(*) = 1
          ) END)
$$;

-- Replace the stricter checks with supersets that accept the longest
-- connector ID (plugin_ plus 32 characters, two underscores and 32 characters).
ALTER TABLE ai_calls
    DROP CONSTRAINT ai_calls_provider_check,
    ADD CONSTRAINT ai_calls_provider_check CHECK (length(provider) <= 73);
ALTER TABLE transactions
    DROP CONSTRAINT transactions_source_check,
    ADD CONSTRAINT transactions_source_check CHECK (source ~ '^[a-z][a-z0-9_.-]{0,72}$');
