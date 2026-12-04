-- 0001: append-only projection of window revisions (milestone 11). One row
-- per window revision, identified by output_id (a hash of the window and the
-- revision). Rows are never updated; queries pick the latest revision per
-- window. The table lives in its own schema so it can move to another
-- database or server by DSN without touching the state store.

CREATE TABLE sf_analytics.aggregate_revisions (
    output_id        text          PRIMARY KEY CHECK (output_id ~ '^[0-9a-f]{32}$'),
    stage            text          NOT NULL,
    tenant_id        text          NOT NULL,
    aggregation_key  text          NOT NULL,
    event_type       text          NOT NULL,
    entity           text          NOT NULL,
    metric           text          NOT NULL,
    window_size_ms   bigint        NOT NULL CHECK (window_size_ms > 0),
    window_start     timestamptz   NOT NULL,
    window_end       timestamptz   NOT NULL CHECK (window_end > window_start),
    revision         bigint        NOT NULL,
    status           text          NOT NULL CHECK (status IN ('provisional', 'final')),
    finalized_by     text          CHECK (finalized_by IN ('watermark', 'end_of_input')),
    count            bigint        NOT NULL CHECK (count > 0),
    sum              numeric(38,6) NOT NULL,
    min              numeric(38,6) NOT NULL,
    max              numeric(38,6) NOT NULL,
    source_partition integer       NOT NULL,
    -- provenance of the first copy stored (duplicates are not stored)
    kafka_topic      text          NOT NULL,
    kafka_partition  integer       NOT NULL,
    kafka_offset     bigint        NOT NULL,
    inserted_at      timestamptz   NOT NULL DEFAULT now(),
    -- the content rule of aggregate records
    CHECK (revision = count + CASE WHEN status = 'final' THEN 1 ELSE 0 END)
);

-- One row per window revision. Revision descending, so the latest-revision
-- query (DISTINCT ON the window, ORDER BY revision DESC) reads the index in
-- order without a sort.
CREATE UNIQUE INDEX aggregate_revisions_window
    ON sf_analytics.aggregate_revisions (stage, tenant_id, aggregation_key COLLATE "C", metric COLLATE "C", window_size_ms, window_start, revision DESC);
