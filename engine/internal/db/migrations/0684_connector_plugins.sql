-- Packages are immutable. Installations retain the selected version after
-- removal so a workspace can recover its integrations and their history.
CREATE TABLE connector_plugin_packages (
    workspace_id uuid NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    digest text NOT NULL,
    connector text NOT NULL,
    version text NOT NULL,
    metadata jsonb NOT NULL,
    artifact bytea NOT NULL,
    trusted boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace_id, digest),
    UNIQUE (workspace_id, connector, version)
);

CREATE TABLE connector_plugins (
    workspace_id uuid NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    connector text NOT NULL,
    digest text NOT NULL,
    status text NOT NULL CHECK (status IN ('enabled', 'disabled', 'removed')),
    generation bigint NOT NULL DEFAULT 1,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace_id, connector),
    FOREIGN KEY (workspace_id, digest) REFERENCES connector_plugin_packages(workspace_id, digest) ON DELETE CASCADE
);

CREATE TABLE connector_plugin_downloads (
    id uuid NOT NULL DEFAULT gen_random_uuid(),
    workspace_id uuid NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    status text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'ready', 'failed')),
    digest text,
    error_code text,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace_id, id),
    FOREIGN KEY (workspace_id, digest) REFERENCES connector_plugin_packages(workspace_id, digest)
);

-- A waiting job keeps its attempt budget and idempotency key.
ALTER TABLE jobs ADD COLUMN paused_connector text;

CREATE TABLE connector_plugin_runs (
    id uuid NOT NULL DEFAULT gen_random_uuid(),
    workspace_id uuid NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    brand_id uuid NOT NULL REFERENCES brands(id) ON DELETE CASCADE,
    integration_id uuid REFERENCES integrations(id) ON DELETE SET NULL,
    connector text NOT NULL,
    digest text NOT NULL,
    operation text NOT NULL,
    status text NOT NULL DEFAULT 'queued' CHECK (status IN ('queued', 'succeeded', 'failed')),
    input jsonb NOT NULL,
    result jsonb,
    error_code text,
    created_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz,
    PRIMARY KEY(workspace_id, brand_id, id)
);

CREATE INDEX connector_plugin_runs_recent ON connector_plugin_runs(workspace_id, brand_id, created_at DESC, id DESC);

CREATE VIEW query.connector_plugin_runs WITH (security_barrier) AS
SELECT x.id, x.brand_id, x.integration_id, x.connector, x.digest,
       x.operation, x.status, x.input, x.result, x.error_code, x.created_at, x.finished_at
FROM connector_plugin_runs x
JOIN query_scopes s ON s.pid = pg_backend_pid() AND x.workspace_id = s.workspace_id
WHERE 'integrations.read' = ANY(s.scopes)
  AND (s.brands IS NULL OR x.brand_id = ANY(s.brands))
  AND (s.brand IS NULL OR x.brand_id = s.brand);
ALTER TABLE jobs ADD COLUMN paused_connector_digest text;
