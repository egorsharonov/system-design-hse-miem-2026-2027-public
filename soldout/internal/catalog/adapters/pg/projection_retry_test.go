package pg

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nikolaysavelev/soldout/internal/platform/db"
)

func TestRetryProjectionWrite(t *testing.T) {
	statementTimeout := fmt.Errorf("catalog: %w", &pgconn.PgError{Code: "57014"})
	permanent := errors.New("неповторяемая ошибка")
	for _, tt := range []struct {
		name  string
		errs  []error
		calls int
		want  error
	}{
		{"временные ошибки", []error{statementTimeout, db.ErrBusy, nil}, 3, nil},
		{"ограничение попыток", []error{statementTimeout, statementTimeout, statementTimeout}, 3, statementTimeout},
		{"постоянная ошибка", []error{permanent}, 1, permanent},
	} {
		t.Run(tt.name, func(t *testing.T) {
			calls := 0
			err := retryProjectionWrite(t.Context(), func() error {
				calls++
				return tt.errs[calls-1]
			})
			if !errors.Is(err, tt.want) || calls != tt.calls {
				t.Fatalf("ошибка %v, вызовов %d, ожидалось %v и %d", err, calls, tt.want, tt.calls)
			}
		})
	}
	t.Run("отмена между попытками", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		calls := 0
		err := retryProjectionWrite(ctx, func() error {
			calls++
			cancel()
			return db.ErrBusy
		})
		if !errors.Is(err, context.Canceled) || calls != 1 {
			t.Fatalf("отмена должна остановить повторы: ошибка %v, вызовов %d", err, calls)
		}
	})
}
