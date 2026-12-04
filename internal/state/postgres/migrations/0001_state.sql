-- 0001: authoritative processing state (inbox, windows, progress, fencing).
-- Forward-only: later changes are new numbered files; applied files are never edited
-- (the migrator verifies checksums).

-- Partition ownership fencing. Acquire increments epoch; every state
-- transaction locks this row and compares its epoch, so a superseded owner
-- cannot change state even if it is still running.
CREATE TABLE sf_partition_owner (
    stage       text        NOT NULL,
    topic       text        NOT NULL,
    partition   integer     NOT NULL CHECK (partition >= 0),
    epoch       bigint      NOT NULL CHECK (epoch > 0),
    owner       text        NOT NULL,
    acquired_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (stage, topic, partition)
);

-- Durable processing position per partition, advanced in the same
-- transaction as the state it covers (monotonic: GREATEST on update).
CREATE TABLE sf_partition_progress (
    stage          text        NOT NULL,
    topic          text        NOT NULL,
    partition      integer     NOT NULL CHECK (partition >= 0),
    next_offset    bigint      NOT NULL CHECK (next_offset >= 0),
    max_event_time timestamptz,
    updated_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (stage, topic, partition)
);

-- Deduplicating inbox: one row per applied identity and processing stage
-- (the stage name carries the processing version, so a new version is a new
-- namespace). Rows are kept for the supported replay horizon; see
-- docs/architecture/state.md before adding retention.
CREATE TABLE sf_inbox (
    tenant_id        text        NOT NULL,
    stage            text        NOT NULL,
    event_id         text        NOT NULL,
    semantic_hash    char(64)    NOT NULL,
    normalized_id    text        NOT NULL,
    event_time       timestamptz NOT NULL, -- when it happened (producer clock)
    ingested_at      timestamptz NOT NULL, -- when the gateway accepted it (server clock)
    source_topic     text        NOT NULL,
    source_partition integer     NOT NULL,
    source_offset    bigint      NOT NULL CHECK (source_offset >= 0),
    processed_at     timestamptz NOT NULL DEFAULT now(), -- when this stage applied it
    PRIMARY KEY (tenant_id, stage, event_id)
);
CREATE INDEX sf_inbox_stage_processed_at ON sf_inbox (stage, processed_at);

-- Same identity seen with a different semantic hash: never applied, kept
-- for operators (and dead-lettered by the aggregator).
CREATE TABLE sf_inbox_conflict (
    tenant_id        text        NOT NULL,
    stage            text        NOT NULL,
    event_id         text        NOT NULL,
    existing_hash    char(64)    NOT NULL,
    conflicting_hash char(64)    NOT NULL,
    source_partition integer     NOT NULL,
    source_offset    bigint      NOT NULL,
    detected_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, stage, event_id, conflicting_hash)
);

-- Window accumulators. Values are exact decimals with 6 fractional digits
-- (the normalizer rounds metrics to 1e-6), so sums do not depend on the
-- order in which contributions arrive. mean = sum / count at query time.
-- Every applied batch updates rows in place (MVCC: a new tuple version per
-- update). Updates touch no indexed column, so with free space on the page
-- PostgreSQL can use heap-only-tuple (HOT) updates; fillfactor reserves it.
CREATE TABLE sf_window_state (
    tenant_id       text           NOT NULL,
    stage           text           NOT NULL,
    aggregation_key text           NOT NULL,
    metric          text           NOT NULL,
    window_size_ms  bigint         NOT NULL CHECK (window_size_ms > 0),
    window_start    timestamptz    NOT NULL,
    event_type      text           NOT NULL,
    entity          text           NOT NULL,
    count           bigint         NOT NULL CHECK (count > 0),
    sum             numeric(38, 6) NOT NULL,
    min             numeric(38, 6) NOT NULL,
    max             numeric(38, 6) NOT NULL CHECK (max >= min),
    revision        bigint         NOT NULL DEFAULT 1 CHECK (revision > 0),
    first_update    timestamptz    NOT NULL DEFAULT now(),
    last_update     timestamptz    NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, stage, aggregation_key, metric, window_size_ms, window_start)
) WITH (fillfactor = 80);
