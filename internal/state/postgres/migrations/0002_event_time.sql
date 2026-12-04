-- 0002: event-time windows (milestone 9): stage definitions, per-stream
-- watermarks, window ownership and finality. Additive over 0001: existing
-- rows keep their values.

-- Immutable stage definitions. A stage's window definition decides results,
-- so a different definition requires a new stage name (the store refuses a
-- mismatch). end_of_input_at is set once by an explicit end-of-input command.
CREATE TABLE sf_stage (
    stage           text        PRIMARY KEY,
    topic           text        NOT NULL,
    window_size_ms  bigint      NOT NULL CHECK (window_size_ms > 0),
    slide_ms        bigint      NOT NULL CHECK (slide_ms > 0 AND slide_ms <= window_size_ms AND window_size_ms % slide_ms = 0),
    out_of_order_ms bigint      NOT NULL CHECK (out_of_order_ms >= 0),
    lateness_ms     bigint      NOT NULL CHECK (lateness_ms >= 0),
    end_of_input_at timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now()
);

-- Watermark state per (stage, input partition, tenant): the maximum applied
-- event time (watermark = max - out_of_order) and the number of non-final
-- windows (bounded by the aggregator's max_open_windows).
CREATE TABLE sf_watermark (
    stage          text        NOT NULL REFERENCES sf_stage (stage),
    partition      integer     NOT NULL CHECK (partition >= 0),
    tenant_id      text        NOT NULL,
    max_event_time timestamptz NOT NULL,
    open_windows   bigint      NOT NULL DEFAULT 0 CHECK (open_windows >= 0),
    updated_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (stage, partition, tenant_id)
);

-- Window ownership and finality. Rows written before this migration have no
-- recorded partition (NULL): they are never finalized by a watermark, only by
-- an explicit end of input. New stages always record it.
ALTER TABLE sf_window_state
    ADD COLUMN partition    integer CHECK (partition >= 0),
    ADD COLUMN window_end   timestamptz,
    ADD COLUMN finalized_at timestamptz,
    ADD COLUMN finalized_by text CHECK (finalized_by IN ('watermark', 'end_of_input'));

UPDATE sf_window_state SET window_end = window_start + window_size_ms * interval '1 millisecond' WHERE window_end IS NULL;

ALTER TABLE sf_window_state
    ALTER COLUMN window_end SET NOT NULL,
    ADD CONSTRAINT sf_window_state_end_after_start CHECK (window_end > window_start),
    ADD CONSTRAINT sf_window_state_finalized CHECK ((finalized_at IS NULL) = (finalized_by IS NULL));

-- Finalization scans only non-final windows of one stream, by end time.
CREATE INDEX sf_window_state_open ON sf_window_state (stage, partition, tenant_id, window_end) WHERE finalized_at IS NULL;
