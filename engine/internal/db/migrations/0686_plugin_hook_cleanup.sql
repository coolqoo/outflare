-- Retire the local address at uninstall, but keep its subscription IDs until
-- the pinned cleanup job confirms their removal at the provider.
ALTER TABLE connection_hooks ADD COLUMN cleanup_job_id bigint;
CREATE UNIQUE INDEX connection_hooks_cleanup_job ON connection_hooks(cleanup_job_id) WHERE cleanup_job_id IS NOT NULL;
