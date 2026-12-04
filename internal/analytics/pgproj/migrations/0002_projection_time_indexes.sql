-- 0002: indexes on insertion time (milestone 12).
-- The query API reports a tenant's last projection insert on every
-- projection response (max(inserted_at) per stage and tenant: an index-only
-- lookup with this index), and the sink prunes superseded revisions older
-- than a horizon (a range of the second index).
CREATE INDEX aggregate_revisions_freshness ON sf_analytics.aggregate_revisions (stage, tenant_id, inserted_at);
CREATE INDEX aggregate_revisions_inserted_at ON sf_analytics.aggregate_revisions (inserted_at);
