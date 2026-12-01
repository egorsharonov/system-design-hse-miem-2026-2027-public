BEGIN;

CREATE TABLE hold_groups (
    id uuid PRIMARY KEY,
    event_id uuid NOT NULL,
    sector_id uuid NOT NULL,
    user_id uuid NOT NULL,
    idempotency_key text NOT NULL CHECK (octet_length(idempotency_key) BETWEEN 1 AND 128),
    seat_count smallint NOT NULL CHECK (seat_count BETWEEN 1 AND 4),
    row_no int NOT NULL CHECK (row_no > 0),
    first_seat_no int NOT NULL CHECK (first_seat_no > 0),
    expires_at timestamptz NOT NULL,
    UNIQUE (event_id, user_id, idempotency_key)
);
COMMENT ON TABLE hold_groups IS 'booking: идемпотентный результат атомарного удержания смежных мест';

ALTER TABLE holds
    ADD COLUMN group_id uuid REFERENCES hold_groups(id),
    ADD COLUMN group_position smallint,
    ADD CONSTRAINT holds_group_position_check CHECK (
        (group_id IS NULL AND group_position IS NULL)
        OR (group_id IS NOT NULL AND group_position IS NOT NULL AND group_position BETWEEN 1 AND 4)
    );

CREATE UNIQUE INDEX holds_group_position_uidx ON holds(group_id, group_position) WHERE group_id IS NOT NULL;

COMMIT;
