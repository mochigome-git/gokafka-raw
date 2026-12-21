-- production.external_lot: lots defined by an outside system's lot list
-- (first user: the FUTEC inspection machine, source = 'futec'), written by
-- gokafka for kind=external_lot posts. General on purpose: only fields
-- every source has get a column; the rest goes in data (jsonb).
--
-- A lot renamed at the source updates the same row: the key is the
-- source's own id for the lot (source_key), which a rename doesn't
-- change. Every version also stays in telemetry.telemetry_raw.
--
-- Apply as a Supabase migration (name: external_lot) in the project
-- gokafka writes to.

CREATE TABLE IF NOT EXISTS production.external_lot (
    id              bigserial PRIMARY KEY,
    tenant_id       uuid        NOT NULL,
    device_id       uuid        NOT NULL,   -- the machine/system the list comes from
    source          text        NOT NULL,   -- e.g. 'futec'
    source_key      text        NOT NULL,   -- source's fixed id for the lot
    line_device_id  uuid,                   -- machine whose realtime data the lot covers
    lot_no          text,                   -- cleaned, e.g. L-12637962
    lot_no_raw      text,                   -- exactly as typed at the source
    lot_note        text,                   -- operator text after the lot number
    model_name      text,                   -- e.g. SDC220
    started_at      timestamptz NOT NULL,
    ended_at        timestamptz,            -- NULL while the lot is still running
    defect_count    numeric,
    data            jsonb,                  -- source-specific fields
    row_hash        text,
    revision        integer     NOT NULL DEFAULT 1,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT external_lot_key UNIQUE (tenant_id, device_id, source, source_key)
);

CREATE INDEX IF NOT EXISTS external_lot_line_time
    ON production.external_lot (line_device_id, started_at, ended_at);
CREATE INDEX IF NOT EXISTS external_lot_lot_no
    ON production.external_lot (tenant_id, lot_no);

ALTER TABLE production.external_lot ENABLE ROW LEVEL SECURITY;
-- gokafka connects as a privileged role and bypasses RLS. Add read
-- policies to match the other production tables before the dashboard
-- reads this table.

-- Example join: realtime rows of the line machine during each lot.
-- The lot number lives only here, so a rename shows up everywhere at once.
--
-- SELECT l.lot_no, l.model_name, t.*
-- FROM production.external_lot l
-- JOIN telemetry.telemetry_raw t
--   ON t.device_id = l.line_device_id
--  AND t.created_at >= l.started_at
--  AND t.created_at <  COALESCE(l.ended_at, now());
