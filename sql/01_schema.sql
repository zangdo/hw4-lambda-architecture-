-- HW4 Lambda Architecture serving layer schema.
-- Loaded automatically by the postgres image on first start (docker-entrypoint-initdb.d),
-- and also applied by `hw4 db init`.

CREATE TABLE IF NOT EXISTS batch_agg (
    category    text PRIMARY KEY,
    cnt         bigint      NOT NULL DEFAULT 0,
    sum_cents   bigint      NOT NULL DEFAULT 0,
    h_covered   bigint      NOT NULL DEFAULT 0,
    updated_at  timestamptz NOT NULL DEFAULT now()
);

-- Every event the speed layer has acknowledged at least once (idempotent by PK).
-- Rows with seq <= H are pruned by the batch job, so the table only holds "future" events.
CREATE TABLE IF NOT EXISTS speed_events (
    event_id     text PRIMARY KEY,
    category     text        NOT NULL,
    amount_cents bigint      NOT NULL,
    seq          bigint      NOT NULL,
    produced_at  timestamptz NOT NULL,
    ingested_at  timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS speed_events_seq_idx ON speed_events (seq);

CREATE TABLE IF NOT EXISTS speed_agg (
    category   text PRIMARY KEY,
    cnt        bigint      NOT NULL DEFAULT 0,
    sum_cents  bigint      NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS system_state (
    id         boolean PRIMARY KEY DEFAULT true CHECK (id),
    h          bigint      NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO system_state (id, h) VALUES (true, 0) ON CONFLICT (id) DO NOTHING;

CREATE TABLE IF NOT EXISTS batch_runs (
    run_id       bigserial PRIMARY KEY,
    started_at   timestamptz NOT NULL,
    finished_at  timestamptz NOT NULL,
    duration_ms  integer     NOT NULL,
    h            bigint      NOT NULL,
    rows_loaded  bigint      NOT NULL,
    note         text
);

-- Q1: COUNT/SUM per category = batch part (seq <= H) + speed part (seq > H)
CREATE OR REPLACE VIEW serving_q1 AS
SELECT
    COALESCE(b.category, s.category)                  AS category,
    COALESCE(b.cnt, 0) + COALESCE(s.cnt, 0)           AS cnt,
    COALESCE(b.sum_cents, 0) + COALESCE(s.sum_cents, 0) AS sum_cents
FROM batch_agg b
FULL OUTER JOIN speed_agg s USING (category);

-- Q2: whole-system totals
CREATE OR REPLACE VIEW serving_q2 AS
SELECT COALESCE(SUM(cnt), 0) AS cnt, COALESCE(SUM(sum_cents), 0) AS sum_cents
FROM serving_q1;
