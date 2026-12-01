package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/nikolaysavelev/soldout/internal/booking/api"
	"github.com/nikolaysavelev/soldout/internal/booking/domain"
	catalogapi "github.com/nikolaysavelev/soldout/internal/catalog/api"
	"github.com/nikolaysavelev/soldout/internal/platform/otel"
	queueapi "github.com/nikolaysavelev/soldout/internal/queue/api"
)

const maxGroupAttempts = 3

// CreateGroupHold подбирает места и сохраняет всю группу в одной транзакции.
func (s *Service) CreateGroupHold(ctx context.Context, in api.CreateGroupHoldInput) (_ api.GroupHold, _ bool, err error) {
	ctx, span := otel.Start(ctx, "booking.CreateGroupHold", otel.String("event.id", in.EventID.String()), otel.String("sector.id", in.SectorID.String()))
	defer otel.End(span, &err)
	if in.EventID == uuid.Nil || in.SectorID == uuid.Nil || in.UserID == uuid.Nil || in.Count < 1 || in.Count > api.MaxTicketsPerUser {
		return api.GroupHold{}, false, fmt.Errorf("%w: нужны event_id, sector_id, user_id и count от 1 до 4", api.ErrValidation)
	}
	if strings.TrimSpace(in.IdempotencyKey) == "" || len(in.IdempotencyKey) > 128 ||
		!utf8.ValidString(in.IdempotencyKey) || strings.ContainsRune(in.IdempotencyKey, '\x00') {
		return api.GroupHold{}, false, fmt.Errorf("%w: нужен непустой Idempotency-Key в UTF-8 длиной до 128 байт без NUL", api.ErrValidation)
	}
	event, err := s.catalog.GetEvent(ctx, in.EventID)
	if err != nil {
		return api.GroupHold{}, false, err
	}
	if event.SalesState != catalogapi.SalesOpen {
		return api.GroupHold{}, false, api.ErrSalesClosed
	}
	if err := s.queue.Validate(ctx, in.AdmissionToken, in.EventID, in.UserID); err != nil {
		if errors.Is(err, queueapi.ErrAdmissionInvalid) {
			return api.GroupHold{}, false, fmt.Errorf("%w: %v", api.ErrAdmissionRequired, err)
		}
		return api.GroupHold{}, false, err
	}
	seats, layoutErr := s.catalog.GroupSeats(ctx, event.VenueID, in.SectorID)
	for range maxGroupAttempts {
		var group api.GroupHold
		var created bool
		err := s.store.InTx(ctx, func(tx Tx) error {
			if err := tx.LockUser(ctx, in.EventID, in.UserID); err != nil {
				return err
			}
			existing, err := tx.FindGroup(ctx, in.EventID, in.UserID, in.IdempotencyKey)
			if err != nil {
				return err
			}
			if existing.ID != uuid.Nil {
				if existing.SectorID != in.SectorID || len(existing.Seats) != in.Count {
					return api.ErrIdempotencyConflict
				}
				group = existing
				return nil
			}
			if layoutErr != nil {
				return layoutErr
			}
			used, err := tx.CountUserHolds(ctx, in.EventID, in.UserID)
			if err != nil {
				return err
			}
			if used+in.Count > api.MaxTicketsPerUser {
				return api.ErrHoldLimit
			}
			if err := tx.LockGroupSector(ctx, in.EventID, in.SectorID); err != nil {
				return err
			}
			group, err = s.allocateGroup(ctx, tx, in, seats)
			created = err == nil
			return err
		})
		if errors.Is(err, api.ErrSeatHeld) {
			continue
		}
		if err != nil {
			return api.GroupHold{}, false, err
		}
		if created {
			for _, seat := range group.Seats {
				s.publishSeat(ctx, group.EventID, seat.SeatID, api.SeatStateHeld, seat.HoldID)
			}
		}
		return group, created, nil
	}
	return api.GroupHold{}, false, api.ErrSeatHeld
}

func (s *Service) allocateGroup(ctx context.Context, tx Tx, in api.CreateGroupHoldInput, seats []catalogapi.SeatPosition) (api.GroupHold, error) {
	searchCtx, searchSpan := otel.Start(ctx, "booking.find_group")
	seatIDs := make([]int64, len(seats))
	for i, seat := range seats {
		seatIDs[i] = seat.ID
	}
	taken, err := tx.GroupTakenSeats(searchCtx, in.EventID, seatIDs)
	if err != nil {
		otel.End(searchSpan, &err)
		return api.GroupHold{}, err
	}
	block := domain.FindAdjacentSeats(seats, taken, in.Count)
	otel.End(searchSpan, nil)
	if len(block) == 0 {
		return api.GroupHold{}, api.ErrNoAdjacentSeats
	}
	return s.writeGroup(ctx, tx, in, block)
}

func (s *Service) writeGroup(ctx context.Context, tx Tx, in api.CreateGroupHoldInput, block []catalogapi.SeatPosition) (_ api.GroupHold, err error) {
	ctx, span := otel.Start(ctx, "booking.write_group")
	defer otel.End(span, &err)
	seatIDs := make([]int64, len(block))
	for i, seat := range block {
		seatIDs[i] = seat.ID
	}
	slices.Sort(seatIDs)
	for _, id := range seatIDs {
		if err := tx.LockSeat(ctx, in.EventID, id); err != nil {
			return api.GroupHold{}, err
		}
	}
	// PostgreSQL хранит микросекунды. Повтор возвращает тот же expires_at, что и первый ответ.
	now := s.now().UTC().Truncate(time.Microsecond)
	ttl := s.opts.HoldTTL.Truncate(time.Microsecond)
	group := api.GroupHold{
		ID: uuid.New(), EventID: in.EventID, SectorID: in.SectorID, UserID: in.UserID,
		Row: block[0].RowNo, FirstSeat: block[0].SeatNo, ExpiresAt: now.Add(ttl),
		Seats: make([]api.GroupHoldSeat, len(block)),
	}
	if err := tx.InsertGroup(ctx, group, in.IdempotencyKey); err != nil {
		return api.GroupHold{}, err
	}
	for i, seat := range block {
		hold := domain.NewHold(in.EventID, seat.ID, in.UserID, now, ttl)
		if err := tx.InsertGroupHold(ctx, group.ID, i+1, hold); err != nil {
			return api.GroupHold{}, err
		}
		group.Seats[i] = api.GroupHoldSeat{HoldID: hold.ID, SeatID: seat.ID}
	}
	return group, nil
}
