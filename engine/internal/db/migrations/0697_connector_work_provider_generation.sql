-- An operation belongs to the provider account selected when it was requested.
-- NULL on earlier jobs means ownership is unknown: never infer it from the
-- integration's present account. Completed work and native generators are unchanged.
ALTER TABLE brand_generations ADD COLUMN provider_generation bigint;
ALTER TABLE connector_plugin_runs ADD COLUMN provider_generation bigint;
