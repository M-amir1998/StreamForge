-- 0003: transactional outbox (milestone 10). Every Apply that changes a
-- window writes a snapshot of it here in the same transaction; a relay
-- publishes the rows to sf.aggregate.v1 and marks them published after the
-- broker acknowledged them.

-- Revisions are derived from content, not from transaction counts, so they do
-- not depend on batch boundaries: a provisional window's revision is its
-- count (contributions folded in); a final window's revision is count + 1.
UPDATE sf_window_state SET revision = count + CASE WHEN finalized_at IS NULL THEN 0 ELSE 1 END;

ALTER TABLE sf_window_state ADD CONSTRAINT sf_window_state_revision
    CHECK (revision = count + CASE WHEN finalized_at IS NULL THEN 0 ELSE 1 END);

CREATE TABLE sf_outbox (
    id              bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    stage           text          NOT NULL,
    tenant_id       text          NOT NULL,
    aggregation_key text          NOT NULL,
    metric          text          NOT NULL,
    window_size_ms  bigint        NOT NULL,
    window_start    timestamptz   NOT NULL,
    window_end      timestamptz   NOT NULL,
    partition       integer,      -- source partition; NULL for windows written before 0002
    event_type      text          NOT NULL,
    entity          text          NOT NULL,
    revision        bigint        NOT NULL CHECK (revision > 0),
    count           bigint        NOT NULL CHECK (count > 0),
    sum             numeric(38,6) NOT NULL,
    min             numeric(38,6) NOT NULL,
    max             numeric(38,6) NOT NULL,
    finalized_by    text          CHECK (finalized_by IN ('watermark', 'end_of_input')),
    created_at      timestamptz   NOT NULL DEFAULT now(),
    -- relay state
    lease_owner     text,
    lease_until     timestamptz,
    attempts        integer       NOT NULL DEFAULT 0,
    published_at    timestamptz,
    parked_at       timestamptz,  -- the broker refused the record permanently
    last_error      text,
    -- one row per window revision
    UNIQUE (stage, tenant_id, aggregation_key, metric, window_size_ms, window_start, revision)
);

-- Claims scan pending rows in id order; pruning scans published rows by age.
CREATE INDEX sf_outbox_pending ON sf_outbox (id) WHERE published_at IS NULL AND parked_at IS NULL;
CREATE INDEX sf_outbox_published ON sf_outbox (published_at) WHERE published_at IS NOT NULL;

-- Unpublished rows per input partition, bounded by the aggregator's
-- max_pending_outbox (the counter lives on the row every batch updates).
ALTER TABLE sf_partition_progress ADD COLUMN outbox_pending bigint NOT NULL DEFAULT 0 CHECK (outbox_pending >= 0);

-- Windows that existed before the outbox get one snapshot each, so every
-- window's latest revision is published at least once. Their pending rows are
-- counted on their partition (rows without a recorded partition are not
-- counted: they come from the bounded milestone-8 stage).
INSERT INTO sf_outbox (stage, tenant_id, aggregation_key, metric, window_size_ms, window_start, window_end, partition,
                       event_type, entity, revision, count, sum, min, max, finalized_by)
SELECT stage, tenant_id, aggregation_key, metric, window_size_ms, window_start, window_end, partition,
       event_type, entity, revision, count, sum, min, max, finalized_by
FROM sf_window_state
ORDER BY stage, tenant_id, aggregation_key, metric, window_size_ms, window_start;

UPDATE sf_partition_progress p SET outbox_pending = c.n
FROM (SELECT o.stage, s.topic, o.partition, count(*) AS n
      FROM sf_outbox o JOIN sf_stage s ON s.stage = o.stage
      WHERE o.partition IS NOT NULL GROUP BY 1, 2, 3) c
WHERE p.stage = c.stage AND p.topic = c.topic AND p.partition = c.partition;
