-- Keep connection-scoped provider IDs separate from legacy source-wide IDs.
ALTER TABLE meetings ADD COLUMN connection_external_id text;
ALTER TABLE deals ADD COLUMN connection_external_id text;

CREATE UNIQUE INDEX meetings_connection_external_idx ON meetings(workspace_id, integration_id, connection_external_id)
    WHERE connection_external_id IS NOT NULL;
CREATE UNIQUE INDEX deals_connection_external_idx ON deals(workspace_id, integration_id, connection_external_id)
    WHERE connection_external_id IS NOT NULL;
