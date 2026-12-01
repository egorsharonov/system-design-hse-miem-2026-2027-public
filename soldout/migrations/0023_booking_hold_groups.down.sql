BEGIN;

DROP INDEX holds_group_position_uidx;
ALTER TABLE holds DROP CONSTRAINT holds_group_position_check, DROP COLUMN group_position, DROP COLUMN group_id;
DROP TABLE hold_groups;

COMMIT;
