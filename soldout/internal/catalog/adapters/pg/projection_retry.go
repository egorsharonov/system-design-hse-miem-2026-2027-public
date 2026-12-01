package pg

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/nikolaysavelev/soldout/internal/platform/db"
)

// retryProjectionWrite повторяет откатившуюся запись проекции до обработки следующего события воркером.
func retryProjectionWrite(ctx context.Context, write func() error) error {
	const maxAttempts = 3
	for attempt := 1; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := write()
		if err == nil || attempt == maxAttempts {
			return err
		}
		var pgErr *pgconn.PgError
		if !errors.Is(err, db.ErrBusy) && !(errors.As(err, &pgErr) && pgErr.Code == "57014") {
			return err
		}
		timer := time.NewTimer(20 * time.Millisecond * time.Duration(attempt))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}
