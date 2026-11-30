package meta

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	drivermysql "github.com/go-sql-driver/mysql"
)

func TestRetryMaintenanceTransactionRetriesDeadlock(t *testing.T) {
	attempts := 0
	err := retryMaintenanceTransaction(context.Background(), func() error {
		attempts++
		if attempts < 3 {
			return &drivermysql.MySQLError{Number: 1213, Message: "deadlock"}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
}

func TestRetryMaintenanceTransactionDoesNotRetryPermanentError(t *testing.T) {
	attempts := 0
	want := errors.New("invalid ownership selector")
	err := retryMaintenanceTransaction(context.Background(), func() error {
		attempts++
		return want
	})
	if !errors.Is(err, want) {
		t.Fatalf("error = %v, want %v", err, want)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
}

func TestRetryMaintenanceTransactionStopsWhenContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	attempts := 0
	err := retryMaintenanceTransaction(ctx, func() error {
		attempts++
		cancel()
		return &drivermysql.MySQLError{Number: 1205, Message: "lock wait timeout"}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context canceled", err)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
}

func TestReservationRetriesExpiredTransactionWithFreshContext(t *testing.T) {
	var contexts []context.Context
	err := retryMaintenanceOwnershipReservation(context.Background(), 10*time.Millisecond, func(ctx context.Context) error {
		contexts = append(contexts, ctx)
		if ctx.Err() != nil {
			t.Fatal("new attempt inherited the expired transaction context")
		}
		if len(contexts) == 1 {
			<-ctx.Done()
			// database/sql may finish its automatic rollback before Commit.
			return sql.ErrTxDone
		}
		return nil
	})
	if err != nil || len(contexts) != 2 {
		t.Fatalf("err=%v attempts=%d, want successful second transaction", err, len(contexts))
	}
	for _, ctx := range contexts {
		if ctx.Err() == nil {
			t.Fatal("attempt context was not released")
		}
	}
}

func TestReservationDoesNotRetryLiveTransactionOrPermanentError(t *testing.T) {
	for _, want := range []error{sql.ErrTxDone, ErrMaintenanceOwnershipStale, errors.New("invalid selector")} {
		attempts := 0
		err := retryMaintenanceOwnershipReservation(context.Background(), time.Second, func(context.Context) error {
			attempts++
			return want
		})
		if !errors.Is(err, want) || attempts != 1 {
			t.Fatalf("error=%v attempts=%d, want immediate %v", err, attempts, want)
		}
	}
}

func TestReservationParentCancellationStopsRetry(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	attempts := 0
	err := retryMaintenanceOwnershipReservation(ctx, time.Second, func(context.Context) error {
		attempts++
		cancel()
		return sql.ErrTxDone
	})
	if !errors.Is(err, context.Canceled) || attempts != 1 {
		t.Fatalf("error=%v attempts=%d, want cancellation after one attempt", err, attempts)
	}
}

func TestReservationExpiredAttemptsAreBounded(t *testing.T) {
	attempts := 0
	err := retryMaintenanceOwnershipReservation(context.Background(), time.Millisecond, func(ctx context.Context) error {
		attempts++
		<-ctx.Done()
		return sql.ErrTxDone
	})
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, sql.ErrTxDone) || attempts != maintenanceTransactionMaxAttempts {
		t.Fatalf("error=%v attempts=%d, want bounded timeout with rollback cause", err, attempts)
	}
}

func TestReservationAlreadyCancelledParentDoesNotStartTransaction(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := retryMaintenanceOwnershipReservation(ctx, time.Second, func(context.Context) error {
		t.Fatal("started transaction after parent cancellation")
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error=%v, want cancellation", err)
	}
}

func TestReservationRetriesExhaustedLockAttempts(t *testing.T) {
	attempts := 0
	err := retryMaintenanceOwnershipReservation(context.Background(), time.Second, func(context.Context) error {
		attempts++
		if attempts <= maintenanceTransactionMaxAttempts {
			return &drivermysql.MySQLError{Number: 1205, Message: "lock wait timeout"}
		}
		return nil
	})
	if err != nil || attempts != maintenanceTransactionMaxAttempts+1 {
		t.Fatalf("error=%v attempts=%d, want successful fresh transaction after lock contention", err, attempts)
	}
}
