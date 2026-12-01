-- Фикстура эксперимента V3. Запускается явно через make group-holds-fixture на свежем стенде.
-- Мероприятие 2: первые 4 сидячих сектора пусты, в 74 остальных заняты первые 6–8 рядов целиком.
-- Нужен стандартный seed 80 000 мест. Мероприятие 1 остаётся доступным для контрольного make storm.
BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '30s';
LOCK TABLE holds, catalog_seat_state, catalog_sector_version IN SHARE ROW EXCLUSIVE MODE;

DO $fixture$
DECLARE
    target_event constant uuid := '10000000-0000-4000-8000-000000000002';
    target_venue uuid;
    seated_sectors integer;
    projected integer;
BEGIN
    SELECT venue_id INTO target_venue FROM events WHERE id = target_event AND sales_state = 'open';
    IF target_venue IS NULL THEN
        RAISE EXCEPTION 'V3: мероприятие 2 должно существовать и быть открытым';
    END IF;
    SELECT count(*) INTO seated_sectors FROM sectors WHERE venue_id = target_venue AND kind = 'seated';
    IF seated_sectors <> 78 THEN
        RAISE EXCEPTION 'V3: нужен seed 80 000 мест, получено сидячих секторов: %', seated_sectors;
    END IF;
    IF EXISTS (SELECT 1 FROM holds WHERE event_id = target_event)
       OR EXISTS (SELECT 1 FROM catalog_seat_state WHERE event_id = target_event) THEN
        RAISE EXCEPTION 'V3: мероприятие 2 уже содержит удержания или проекцию, нужен свежий стенд';
    END IF;

    WITH numbered_sectors AS (
        SELECT id, row_number() OVER (ORDER BY id) AS sector_no
        FROM sectors
        WHERE venue_id = target_venue AND kind = 'seated'
    ), fixture_seats AS (
        SELECT s.id AS seat_id, s.sector_id
        FROM numbered_sectors sec
        JOIN seats s ON s.sector_id = sec.id
        WHERE sec.sector_no > 4 AND s.row_no BETWEEN 1 AND 6 + sec.sector_no % 3
    ), new_holds AS (
        INSERT INTO holds (id, event_id, seat_id, user_id, status, expires_at)
        SELECT ('40000000-0000-4000-8000-' || lpad(to_hex(seat_id), 12, '0'))::uuid,
               target_event, seat_id,
               ('50000000-0000-4000-8000-' || lpad(to_hex(seat_id), 12, '0'))::uuid,
               'active', now() + interval '30 minutes'
        FROM fixture_seats
        RETURNING seat_id
    ), sector_versions AS (
        INSERT INTO catalog_sector_version (event_id, sector_id, version)
        SELECT target_event, sector_id, 1 FROM fixture_seats GROUP BY sector_id
        ON CONFLICT (event_id, sector_id) DO UPDATE
        SET version = catalog_sector_version.version + 1, updated_at = now()
        RETURNING sector_id, version
    )
    INSERT INTO catalog_seat_state (event_id, seat_id, sector_id, state, version)
    SELECT target_event, h.seat_id, s.sector_id, 'held', v.version
    FROM new_holds h
    JOIN fixture_seats s ON s.seat_id = h.seat_id
    JOIN sector_versions v ON v.sector_id = s.sector_id;

    GET DIAGNOSTICS projected = ROW_COUNT;
    IF projected <> 25900 THEN
        RAISE EXCEPTION 'V3: ожидалось 25 900 мест в фикстуре, получено %', projected;
    END IF;
    RAISE NOTICE 'V3: добавлено % активных удержаний и записей проекции, TTL 30 мин', projected;
END
$fixture$;

ANALYZE holds;
ANALYZE catalog_seat_state;
ANALYZE catalog_sector_version;
COMMIT;
