package domain

import (
	"slices"
	"testing"

	catalogapi "github.com/nikolaysavelev/soldout/internal/catalog/api"
)

func TestFindAdjacentSeats(t *testing.T) {
	seats := []catalogapi.SeatPosition{
		{ID: 54, RowNo: 1, SeatNo: 1}, {ID: 28, RowNo: 1, SeatNo: 3}, {ID: 22, RowNo: 1, SeatNo: 4},
		{ID: 35, RowNo: 2, SeatNo: 1}, {ID: 90, RowNo: 2, SeatNo: 2}, {ID: 15, RowNo: 2, SeatNo: 3},
		{ID: 10, RowNo: 2, SeatNo: 4},
	}
	for _, tt := range []struct {
		name  string
		count int
		taken map[int64]struct{}
		want  []int64
	}{
		{name: "первый подходящий", count: 2, want: []int64{28, 22}},
		{name: "блок после занятого", count: 2, taken: map[int64]struct{}{28: {}, 90: {}}, want: []int64{15, 10}},
		{name: "следующий ряд целиком", count: 4, want: []int64{35, 90, 15, 10}},
		{name: "нет отрезка", count: 4, taken: map[int64]struct{}{90: {}}},
		{name: "одно место", count: 1, want: []int64{54}},
		{name: "невалидное количество", count: 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			block := FindAdjacentSeats(seats, tt.taken, tt.count)
			var ids []int64
			for _, seat := range block {
				ids = append(ids, seat.ID)
			}
			if !slices.Equal(ids, tt.want) {
				t.Fatalf("получено %v, ожидалось %v", ids, tt.want)
			}
		})
	}
}
