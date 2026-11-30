-- Last verified release list, shared by the workspace's plugin store.
CREATE TABLE connector_plugin_catalogs (
    workspace_id uuid PRIMARY KEY REFERENCES workspaces(id) ON DELETE CASCADE,
    entries jsonb NOT NULL,
    source text NOT NULL,
    refreshed_at timestamptz NOT NULL DEFAULT now()
);
