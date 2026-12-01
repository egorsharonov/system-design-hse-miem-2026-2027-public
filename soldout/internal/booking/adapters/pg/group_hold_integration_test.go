package pg_test

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	bookingpg "github.com/nikolaysavelev/soldout/internal/booking/adapters/pg"
	"github.com/nikolaysavelev/soldout/internal/booking/api"
	"github.com/nikolaysavelev/soldout/internal/booking/app"
	"github.com/nikolaysavelev/soldout/internal/booking/domain"
	catalogapi "github.com/nikolaysavelev/soldout/internal/catalog/api"
	"github.com/stretchr/testify/require"
)

type groupCatalog struct {
	fakeCatalog
	layouts map[uuid.UUID][]catalogapi.SeatPosition
}

func (c groupCatalog) GroupSeats(_ context.Context, venueID, sectorID uuid.UUID) ([]catalogapi.SeatPosition, error) {
	if seats, ok := c.layouts[sectorID]; ok && venueID == c.venueID {
		return seats, nil
	}
	return nil, catalogapi.ErrSectorNotFound
}

func TestConcurrentGroupHolds(t *testing.T) {
	ctx, pool := bookingTestDB(t)
	event := uuid.MustParse("10000000-0000-4000-8000-000000000001")
	venue := uuid.MustParse("20000000-0000-4000-8000-000000000001")
	sector, contestedSector := uuid.New(), uuid.New()
	row := func(firstID int64) []catalogapi.SeatPosition {
		out := make([]catalogapi.SeatPosition, 4)
		for i := range out {
			out[i] = catalogapi.SeatPosition{ID: firstID + int64(i), RowNo: 1, SeatNo: i + 1}
		}
		return out
	}
	store := bookingpg.New(pool)
	firstRow := row(1)
	firstRow[0].ID, firstRow[1].ID = firstRow[1].ID, firstRow[0].ID
	svc := app.New(store, groupCatalog{fakeCatalog{event, venue}, map[uuid.UUID][]catalogapi.SeatPosition{
		sector: firstRow, contestedSector: row(101),
	}}, fakeQueue{}, fakePayment{}, fakeTickets{}, app.Options{TicketPriceMinor: 100}, slog.Default())
	input := func(s, user uuid.UUID, key string) api.CreateGroupHoldInput {
		return api.CreateGroupHoldInput{EventID: event, SectorID: s, UserID: user, Count: 4, AdmissionToken: "ok", IdempotencyKey: key}
	}

	t.Run("создание и одновременные повторы", func(t *testing.T) {
		in := input(sector, uuid.New(), "same-key")
		for _, key := range []string{"", " ", "\x00", "\xff"} {
			_, _, err := svc.CreateGroupHold(ctx, input(sector, in.UserID, key))
			require.ErrorIs(t, err, api.ErrValidation)
		}
		type result struct {
			group   api.GroupHold
			created bool
			err     error
		}
		const workers = 12
		start, results := make(chan struct{}), make(chan result, workers)
		for range workers {
			go func() {
				<-start
				group, created, err := svc.CreateGroupHold(ctx, in)
				results <- result{group, created, err}
			}()
		}
		close(start)
		var group api.GroupHold
		var created int
		for range workers {
			got := <-results
			require.NoError(t, got.err)
			if group.ID == uuid.Nil {
				group = got.group
			}
			require.Equal(t, group, got.group)
			if got.created {
				created++
			}
		}
		require.Equal(t, 1, created)
		require.Len(t, group.Seats, 4)
		for i, seat := range group.Seats {
			require.Equal(t, firstRow[i].ID, seat.SeatID)
		}
		changed := in
		changed.Count--
		_, _, err := svc.CreateGroupHold(ctx, changed)
		require.ErrorIs(t, err, api.ErrIdempotencyConflict)
		changed = in
		changed.SectorID = uuid.New()
		_, _, err = svc.CreateGroupHold(ctx, changed)
		require.ErrorIs(t, err, api.ErrIdempotencyConflict)
		_, _, err = svc.CreateGroupHold(ctx, input(sector, uuid.New(), "same-key"))
		require.ErrorIs(t, err, api.ErrNoAdjacentSeats)

		// Обычный checkout принимает идентификаторы всех мест группы.
		var holdIDs []uuid.UUID
		for _, seat := range group.Seats {
			holdIDs = append(holdIDs, seat.HoldID)
		}
		order, _, err := svc.CreateOrder(ctx, api.CreateOrderInput{HoldIDs: holdIDs, UserID: group.UserID, IdempotencyKey: "group-order"})
		require.NoError(t, err)
		require.EqualValues(t, 400, order.AmountMinor)
		paid, err := svc.PayOrder(ctx, api.PayOrderInput{OrderID: order.ID})
		require.NoError(t, err)
		require.Equal(t, api.OrderPaid, paid.Status)
		replay, newGroup, err := svc.CreateGroupHold(ctx, in)
		require.NoError(t, err)
		require.False(t, newGroup)
		require.Equal(t, group, replay)
	})

	t.Run("лимит при параллельных одиночных и групповой заявках", func(t *testing.T) {
		user := uuid.New()
		const singles = 12
		start, results := make(chan struct{}), make(chan error, singles+1)
		for i := range singles {
			go func() {
				<-start
				_, err := svc.CreateHold(ctx, api.CreateHoldInput{EventID: event, SeatID: 201 + int64(i), UserID: user, AdmissionToken: "ok"})
				results <- err
			}()
		}
		go func() {
			<-start
			_, _, err := svc.CreateGroupHold(ctx, input(contestedSector, user, "mixed"))
			results <- err
		}()
		close(start)
		for range singles + 1 {
			err := <-results
			if err != nil {
				require.ErrorIs(t, err, api.ErrHoldLimit)
			}
		}
		var used int
		err := store.InTx(ctx, func(tx app.Tx) error {
			var err error
			used, err = tx.CountUserHolds(ctx, event, user)
			return err
		})
		require.NoError(t, err)
		require.Equal(t, api.MaxTicketsPerUser, used)
	})
}

func TestGroupHoldRollsBackOnCompetingSingleSeat(t *testing.T) {
	ctx, pool := bookingTestDB(t)
	event := uuid.MustParse("10000000-0000-4000-8000-000000000001")
	venue := uuid.MustParse("20000000-0000-4000-8000-000000000001")
	sector, user := uuid.New(), uuid.New()
	store := bookingpg.New(pool)
	svc := app.New(store, groupCatalog{fakeCatalog{event, venue}, map[uuid.UUID][]catalogapi.SeatPosition{
		sector: {{ID: 1, RowNo: 1, SeatNo: 1}, {ID: 2, RowNo: 1, SeatNo: 2}, {ID: 4, RowNo: 1, SeatNo: 3}, {ID: 6, RowNo: 1, SeatNo: 4}},
	}}, fakeQueue{}, fakePayment{}, fakeTickets{}, app.Options{}, slog.Default())

	locked, proceed := make(chan struct{}), make(chan struct{})
	singleDone, groupDone := make(chan error, 1), make(chan error, 1)
	var release sync.Once
	proceedWithSingle := func() { release.Do(func() { close(proceed) }) }
	defer proceedWithSingle()
	go func() {
		singleDone <- store.InTx(ctx, func(tx app.Tx) error {
			if err := tx.LockSeat(ctx, event, 4); err != nil {
				return err
			}
			close(locked)
			<-proceed
			return tx.InsertHold(ctx, domain.NewHold(event, 4, uuid.New(), time.Now(), time.Minute))
		})
	}()
	select {
	case <-locked:
	case err := <-singleDone:
		t.Fatalf("подготовка конкурирующего hold: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	go func() {
		_, _, err := svc.CreateGroupHold(ctx, api.CreateGroupHoldInput{
			EventID: event, SectorID: sector, UserID: user, Count: 4, AdmissionToken: "ok", IdempotencyKey: "rollback",
		})
		groupDone <- err
	}()
	require.Eventually(t, func() bool {
		var waiting bool
		err := pool.QueryRow(ctx, "/* test */ SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted)").Scan(&waiting)
		return err == nil && waiting
	}, 5*time.Second, 10*time.Millisecond, "группа должна выбрать отрезок до фиксации одиночного hold")
	proceedWithSingle()
	require.NoError(t, <-singleDone)
	require.ErrorIs(t, <-groupDone, api.ErrNoAdjacentSeats)
	var groups, members int
	err := pool.QueryRow(ctx, `/* test */ SELECT (SELECT count(*) FROM hold_groups WHERE user_id = $1),
		(SELECT count(*) FROM holds WHERE user_id = $1)`, user).Scan(&groups, &members)
	require.NoError(t, err)
	require.Zero(t, groups)
	require.Zero(t, members)
	_, err = svc.CreateHold(ctx, api.CreateHoldInput{EventID: event, SeatID: 1, UserID: user, AdmissionToken: "ok"})
	if errors.Is(err, api.ErrSeatHeld) {
		t.Fatal("первое место группы осталось занятым после отката")
	}
	require.NoError(t, err)
}
