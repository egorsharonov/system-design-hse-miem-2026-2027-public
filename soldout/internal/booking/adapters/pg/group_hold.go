package pg

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nikolaysavelev/soldout/internal/booking/api"
	"github.com/nikolaysavelev/soldout/internal/booking/domain"
	"github.com/nikolaysavelev/soldout/internal/platform/db"
)

// LockUser сериализует проверку общего лимита у одиночной и групповой операций.
func (q *queries) LockUser(ctx context.Context, eventID, userID uuid.UUID) error {
	_, err := q.db.Exec(ctx, `/* booking.lock_user */
		SELECT pg_advisory_xact_lock(hashtextextended($1::text || '/' || $2::text, 0))`, eventID, userID)
	if err != nil {
		return fmt.Errorf("booking/pg: lock user: %w", err)
	}
	return nil
}

// LockGroupSector оставляет один поиск групп на сектор, не блокируя другие секторы и обычное удержание.
func (q *queries) LockGroupSector(ctx context.Context, eventID, sectorID uuid.UUID) error {
	_, err := q.db.Exec(ctx, `/* booking.lock_group_sector */
		SELECT pg_advisory_xact_lock(hashtextextended($1::text || '/' || $2::text, 1))`, eventID, sectorID)
	if err != nil {
		return fmt.Errorf("booking/pg: lock group sector: %w", err)
	}
	return nil
}

func (q *queries) FindGroup(ctx context.Context, eventID, userID uuid.UUID, key string) (api.GroupHold, error) {
	result := api.GroupHold{EventID: eventID, UserID: userID}
	var count int
	var holdIDs []uuid.UUID
	var seatIDs []int64
	err := q.db.QueryRow(ctx, `/* booking.find_group_hold */
		SELECT g.id, g.sector_id, g.row_no, g.first_seat_no, g.expires_at, g.seat_count,
			array_agg(h.id ORDER BY h.group_position) FILTER (WHERE h.id IS NOT NULL),
			array_agg(h.seat_id ORDER BY h.group_position) FILTER (WHERE h.id IS NOT NULL)
		FROM hold_groups g LEFT JOIN holds h ON h.group_id = g.id
		WHERE g.event_id = $1 AND g.user_id = $2 AND g.idempotency_key = $3
		GROUP BY g.id`, eventID, userID, key).
		Scan(&result.ID, &result.SectorID, &result.Row, &result.FirstSeat, &result.ExpiresAt, &count, &holdIDs, &seatIDs)
	if errors.Is(err, pgx.ErrNoRows) {
		return api.GroupHold{}, nil
	}
	if err != nil {
		return api.GroupHold{}, fmt.Errorf("booking/pg: find group hold: %w", err)
	}
	if len(holdIDs) != count || len(seatIDs) != count {
		return api.GroupHold{}, fmt.Errorf("booking/pg: неполный состав группы %s", result.ID)
	}
	result.ExpiresAt = result.ExpiresAt.UTC()
	result.Seats = make([]api.GroupHoldSeat, count)
	for i := range result.Seats {
		result.Seats[i] = api.GroupHoldSeat{HoldID: holdIDs[i], SeatID: seatIDs[i]}
	}
	return result, nil
}

func (q *queries) GroupTakenSeats(ctx context.Context, eventID uuid.UUID, seatIDs []int64) (map[int64]struct{}, error) {
	if len(seatIDs) == 0 {
		return nil, nil
	}
	minID, maxID := seatIDs[0], seatIDs[0]
	for _, id := range seatIDs[1:] {
		minID = min(minID, id)
		maxID = max(maxID, id)
	}
	var rows pgx.Rows
	var err error
	if maxID-minID == int64(len(seatIDs)-1) {
		// ID уникальны в геометрии. Для сплошного диапазона PostgreSQL читает один диапазон индекса.
		rows, err = q.db.Query(ctx, `/* booking.group_taken_range */
			SELECT seat_id FROM holds WHERE event_id = $1 AND status IN ('active', 'confirmed') AND seat_id BETWEEN $2 AND $3`,
			eventID, minID, maxID)
	} else {
		rows, err = q.db.Query(ctx, `/* booking.group_taken_ids */
			SELECT seat_id FROM holds WHERE event_id = $1 AND status IN ('active', 'confirmed') AND seat_id = ANY($2)`,
			eventID, seatIDs)
	}
	if err != nil {
		return nil, fmt.Errorf("booking/pg: group taken seats: %w", err)
	}
	defer rows.Close()
	taken := make(map[int64]struct{})
	for rows.Next() {
		var seatID int64
		if err := rows.Scan(&seatID); err != nil {
			return nil, fmt.Errorf("booking/pg: scan taken seat: %w", err)
		}
		taken[seatID] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("booking/pg: read taken seats: %w", err)
	}
	return taken, nil
}

func (q *queries) InsertGroup(ctx context.Context, group api.GroupHold, key string) error {
	_, err := q.db.Exec(ctx, `/* booking.insert_group */
		INSERT INTO hold_groups (id, event_id, sector_id, user_id, idempotency_key, seat_count, row_no, first_seat_no, expires_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`, group.ID, group.EventID, group.SectorID, group.UserID, key,
		len(group.Seats), group.Row, group.FirstSeat, group.ExpiresAt)
	if err != nil {
		return fmt.Errorf("booking/pg: insert group: %w", err)
	}
	return nil
}

func (q *queries) InsertGroupHold(ctx context.Context, groupID uuid.UUID, position int, h domain.Hold) error {
	_, err := q.db.Exec(ctx, `/* booking.insert_group_hold */
		INSERT INTO holds (id, event_id, seat_id, user_id, status, expires_at, created_at, group_id, group_position)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
		h.ID, h.EventID, h.SeatID, h.UserID, h.Status, h.ExpiresAt, h.CreatedAt, groupID, position)
	if db.IsUniqueViolation(err, "uniq_active_hold") || db.IsUniqueViolation(err, "holds_taken_uidx") {
		return api.ErrSeatHeld
	}
	if err != nil {
		return fmt.Errorf("booking/pg: insert group hold: %w", err)
	}
	return nil
}
