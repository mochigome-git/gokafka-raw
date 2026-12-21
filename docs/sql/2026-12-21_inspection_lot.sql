-- production.inspection_lot: one row per lot from the FUTEC inspection
-- machine's lot list, written by gokafka for kind=inspection_lot posts.
-- A rename on the machine updates the same row (keyed on lot_key =
-- ロット番号(ハード), which never changes for a lot). Every version also
-- stays in telemetry.telemetry_raw as history.
--
-- NOT applied automatically. Run it once in the database gokafka writes to.

CREATE TABLE IF NOT EXISTS production.inspection_lot (
    id              bigserial PRIMARY KEY,
    tenant_id       uuid        NOT NULL,
    device_id       uuid        NOT NULL,   -- the inspection machine
    line_device_id  uuid,                   -- the gopub-edge machine on the same line (for the join)
    lot_key         bigint      NOT NULL,   -- ロット番号(ハード)
    save_no         bigint,                 -- 保存番号
    lot_no          text,                   -- cleaned, e.g. L-12637962
    lot_no_raw      text,                   -- exactly as typed on the machine
    lot_note        text,                   -- text after the lot number, e.g. THIS JR NO USE E.A
    job_name        text,                   -- model name, e.g. SDC220
    started_at      timestamptz NOT NULL,
    ended_at        timestamptz,            -- NULL while the lot is still being inspected
    start_len_m     numeric,
    end_len_m       numeric,
    total_defects   integer,
    detail          jsonb,                  -- rank counts, comments, image counts...
    row_hash        text,
    revision        integer     NOT NULL DEFAULT 1,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT inspection_lot_key UNIQUE (tenant_id, device_id, lot_key)
);

CREATE INDEX IF NOT EXISTS inspection_lot_line_time
    ON production.inspection_lot (line_device_id, started_at, ended_at);

-- Example join: realtime rows of the line machine during each inspected lot.
-- Because the lot number lives only here, a rename shows up everywhere at once.
--
-- SELECT l.lot_no, l.job_name, t.*
-- FROM production.inspection_lot l
-- JOIN telemetry.telemetry_raw t
--   ON t.device_id = l.line_device_id
--  AND t.created_at >= l.started_at
--  AND t.created_at <  COALESCE(l.ended_at, now());
