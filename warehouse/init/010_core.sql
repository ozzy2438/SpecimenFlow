-- Core schemas, audit, quarantine, raw landing, and stream inbox.
-- Idempotent: safe to re-run.

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ops;
CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS ops.ingest_run (
    run_id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    started_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at         TIMESTAMPTZ,
    status              TEXT NOT NULL DEFAULT 'running'
                        CHECK (status IN ('running', 'success', 'failed', 'partial')),
    source_name         TEXT NOT NULL,
    source_uri          TEXT,
    replay_mode         TEXT NOT NULL DEFAULT 'local',
    notes               TEXT
);

CREATE TABLE IF NOT EXISTS ops.load_audit (
    audit_id            BIGSERIAL PRIMARY KEY,
    run_id              UUID NOT NULL REFERENCES ops.ingest_run (run_id),
    table_name          TEXT NOT NULL,
    action              TEXT NOT NULL,
    row_count           BIGINT NOT NULL DEFAULT 0,
    details             JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.quarantine_lab_event (
    quarantine_id       BIGSERIAL PRIMARY KEY,
    run_id              UUID REFERENCES ops.ingest_run (run_id),
    labevent_id         BIGINT,
    severity            TEXT NOT NULL CHECK (severity IN ('critical', 'warning')),
    reason_code         TEXT NOT NULL,
    reason_detail       TEXT,
    payload             JSONB NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS quarantine_labevent_idx
    ON ops.quarantine_lab_event (labevent_id);
CREATE INDEX IF NOT EXISTS quarantine_reason_idx
    ON ops.quarantine_lab_event (reason_code, severity);

CREATE TABLE IF NOT EXISTS ops.reconciliation (
    recon_id            BIGSERIAL PRIMARY KEY,
    run_id              UUID NOT NULL REFERENCES ops.ingest_run (run_id),
    source_name         TEXT NOT NULL,
    source_count        BIGINT NOT NULL,
    raw_count           BIGINT NOT NULL,
    fact_count          BIGINT NOT NULL,
    quarantine_critical BIGINT NOT NULL,
    duplicate_dropped   BIGINT NOT NULL,
    unexplained_count   BIGINT NOT NULL,
    explainable         BOOLEAN NOT NULL,
    formula             TEXT NOT NULL,
    details             JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.pipeline_watermark (
    watermark_name      TEXT PRIMARY KEY,
    watermark_ts        TIMESTAMPTZ NOT NULL,
    value_json          JSONB NOT NULL DEFAULT '{}'::jsonb,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.event_latency (
    labevent_id             BIGINT PRIMARY KEY,
    source_event_time       TIMESTAMPTZ NOT NULL,
    replay_event_time       TIMESTAMPTZ NOT NULL,
    ingested_at             TIMESTAMPTZ NOT NULL,
    warehouse_available_at  TIMESTAMPTZ NOT NULL,
    mart_available_at       TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS raw.mimic_labevents (
    labevent_id         BIGINT PRIMARY KEY,
    subject_id          BIGINT,
    hadm_id             BIGINT,
    specimen_id         BIGINT,
    itemid              INTEGER,
    order_provider_id   TEXT,
    charttime           TIMESTAMP,
    storetime           TIMESTAMP,
    value               TEXT,
    valuenum            DOUBLE PRECISION,
    valueuom            TEXT,
    ref_range_lower     DOUBLE PRECISION,
    ref_range_upper     DOUBLE PRECISION,
    flag                TEXT,
    priority            TEXT,
    comments            TEXT,
    _load_run_id        UUID NOT NULL,
    _ingested_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    _source_file        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.mimic_d_labitems (
    itemid              INTEGER PRIMARY KEY,
    label               TEXT,
    fluid               TEXT,
    category            TEXT,
    loinc_code          TEXT,
    _load_run_id        UUID NOT NULL,
    _ingested_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    _source_file        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.mimic_admissions (
    subject_id          BIGINT NOT NULL,
    hadm_id             BIGINT PRIMARY KEY,
    admittime           TIMESTAMP,
    dischtime           TIMESTAMP,
    deathtime           TIMESTAMP,
    admission_type      TEXT,
    admit_provider_id   TEXT,
    admission_location  TEXT,
    discharge_location  TEXT,
    insurance           TEXT,
    language            TEXT,
    marital_status      TEXT,
    race                TEXT,
    edregtime           TIMESTAMP,
    edouttime           TIMESTAMP,
    hospital_expire_flag INTEGER,
    _load_run_id        UUID NOT NULL,
    _ingested_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    _source_file        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.mimic_transfers (
    subject_id          BIGINT,
    hadm_id             BIGINT,
    transfer_id         BIGINT PRIMARY KEY,
    eventtype           TEXT,
    careunit            TEXT,
    intime              TIMESTAMP,
    outtime             TIMESTAMP,
    _load_run_id        UUID NOT NULL,
    _ingested_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    _source_file        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS raw.mimic_services (
    subject_id          BIGINT,
    hadm_id             BIGINT,
    transfertime        TIMESTAMP,
    prev_service        TEXT,
    curr_service        TEXT,
    _load_run_id        UUID NOT NULL,
    _ingested_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    _source_file        TEXT NOT NULL,
    PRIMARY KEY (hadm_id, transfertime, curr_service)
);

CREATE TABLE IF NOT EXISTS raw.mimic_patients (
    subject_id          BIGINT PRIMARY KEY,
    gender              TEXT,
    anchor_age          INTEGER,
    anchor_year         INTEGER,
    anchor_year_group   TEXT,
    dod                 DATE,
    _load_run_id        UUID NOT NULL,
    _ingested_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    _source_file        TEXT NOT NULL
);

-- Near-real-time inbox (local transport equivalent of a Kinesis shard iterator)
CREATE TABLE IF NOT EXISTS raw.stream_inbox (
    inbox_id            BIGSERIAL PRIMARY KEY,
    payload             JSONB NOT NULL,
    replay_event_time   TIMESTAMPTZ NOT NULL,
    received_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at        TIMESTAMPTZ,
    process_error       TEXT
);

CREATE INDEX IF NOT EXISTS stream_inbox_unprocessed_idx
    ON raw.stream_inbox (inbox_id)
    WHERE processed_at IS NULL;

-- Canonical stream landing (typed, idempotent on labevent_id)
CREATE TABLE IF NOT EXISTS raw.stream_lab_events (
    labevent_id             BIGINT PRIMARY KEY,
    subject_id              BIGINT,
    hadm_id                 BIGINT,
    specimen_id             BIGINT,
    itemid                  INTEGER,
    order_provider_id       TEXT,
    charttime               TIMESTAMP,
    storetime               TIMESTAMP,
    value                   TEXT,
    valuenum                DOUBLE PRECISION,
    valueuom                TEXT,
    ref_range_lower         DOUBLE PRECISION,
    ref_range_upper         DOUBLE PRECISION,
    flag                    TEXT,
    priority                TEXT,
    comments                TEXT,
    source_event_time       TIMESTAMPTZ NOT NULL,
    replay_event_time       TIMESTAMPTZ NOT NULL,
    ingested_at             TIMESTAMPTZ NOT NULL,
    warehouse_available_at  TIMESTAMPTZ NOT NULL,
    payload_hash            TEXT NOT NULL,
    _load_run_id            UUID
);

CREATE INDEX IF NOT EXISTS mimic_labevents_charttime_idx
    ON raw.mimic_labevents (charttime, labevent_id);

CREATE INDEX IF NOT EXISTS stream_lab_events_replay_idx
    ON raw.stream_lab_events (replay_event_time);
CREATE INDEX IF NOT EXISTS stream_lab_events_priority_item_idx
    ON raw.stream_lab_events (priority, itemid);

CREATE INDEX IF NOT EXISTS event_latency_replay_idx
    ON ops.event_latency (replay_event_time);

-- Idempotent ingest of Lambda JSONL objects from S3 stream/quarantine prefixes
CREATE TABLE IF NOT EXISTS ops.s3_object_ingest (
    s3_key          TEXT PRIMARY KEY,
    source          TEXT NOT NULL DEFAULT 'stream',
    etag            TEXT,
    row_count       BIGINT NOT NULL DEFAULT 0,
    upserted        BIGINT NOT NULL DEFAULT 0,
    quarantined     BIGINT NOT NULL DEFAULT 0,
    run_id          UUID REFERENCES ops.ingest_run (run_id),
    processed_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
