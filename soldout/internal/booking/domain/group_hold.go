package domain

import catalogapi "github.com/nikolaysavelev/soldout/internal/catalog/api"

// FindAdjacentSeats ищет первый полный свободный отрезок в порядке (ряд, номер места).
func FindAdjacentSeats(seats []catalogapi.SeatPosition, taken map[int64]struct{}, count int) []catalogapi.SeatPosition {
	if count <= 0 {
		return nil
	}
	run := 0
	for i, seat := range seats {
		if _, occupied := taken[seat.ID]; occupied {
			run = 0
			continue
		}
		if i > 0 && (seat.RowNo != seats[i-1].RowNo || seat.SeatNo != seats[i-1].SeatNo+1) {
			run = 0
		}
		run++
		if run == count {
			return seats[i+1-count : i+1]
		}
	}
	return nil
}
