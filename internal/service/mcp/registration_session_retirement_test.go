package mcp

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestDeregisterCanceledDuringSessionRetirement(t *testing.T) {
	for _, test := range []struct {
		name     string
		closeErr error
	}{
		{name: "successful close"},
		{name: "failed close", closeErr: errors.New("fixture close failure")},
	} {
		t.Run(test.name, func(t *testing.T) {
			m, input, fixture := registrationSessionCleanupFixture(t)
			guard, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			ctx, cancel := context.WithCancel(guard)
			closing, release := make(chan struct{}), make(chan struct{})
			releaseClose := sync.OnceFunc(func() { close(release) })
			fixture.closeErr = test.closeErr
			fixture.afterClose = func() {
				close(closing)
				<-release
			}
			done := make(chan struct{})
			var deregisterErr error
			go func() {
				defer close(done)
				deregisterErr = m.DeregisterMcpServerContext(ctx, input.Name)
			}()
			defer func() {
				cancel()
				releaseClose()
				<-done
				_ = m.ShutdownWithError(guard)
			}()

			select {
			case <-closing:
			case <-guard.Done():
				t.Fatal("deregistration did not start the close")
			}
			cancel()
			select {
			case <-done:
			case <-guard.Done():
				t.Fatal("canceled deregistration did not return while close was blocked")
			}
			row, err := m.lifecycle(guard, input.Name)
			require.NoError(t, err)
			require.NotNil(t, row)
			require.True(t, row.Fenced)
			require.True(t, row.CleanupPending)
			require.ErrorIs(t, deregisterErr, context.Canceled)
			require.NotEqual(t, context.Canceled, deregisterErr)
			var closeErr *registrationSessionCloseError
			require.False(t, errors.As(deregisterErr, &closeErr), "pending close reported as a completed failure: %v", deregisterErr)

			require.NoError(t, m.registration.lock(guard))
			worker := m.registration.workers[input.Name]
			m.registration.unlock()
			require.NotNil(t, worker)
			select {
			case <-worker.done:
				t.Fatal("registration worker finished while the client close was blocked")
			default:
			}
			retryCtx, stopRetry := context.WithTimeout(guard, 50*time.Millisecond)
			err = m.DeregisterMcpServerContext(retryCtx, input.Name)
			stopRetry()
			require.ErrorIs(t, err, context.DeadlineExceeded)

			releaseClose()
			select {
			case <-worker.done:
			case <-guard.Done():
				t.Fatal("registration worker did not reconcile after close completed")
			}
			row, err = m.lifecycle(guard, input.Name)
			require.NoError(t, err)
			require.NotNil(t, row)
			require.True(t, row.Fenced)
			if test.closeErr != nil {
				require.True(t, row.CleanupPending)
				err = m.DeregisterMcpServerContext(guard, input.Name)
				require.ErrorIs(t, err, test.closeErr)
				require.ErrorAs(t, err, &closeErr)
				require.ErrorIs(t, m.ShutdownRegistrations(guard), test.closeErr)
			} else {
				require.False(t, row.CleanupPending)
				require.NoError(t, m.DeregisterMcpServerContext(guard, input.Name))
				row, err = m.lifecycle(guard, input.Name)
				require.NoError(t, err)
				require.NotNil(t, row)
				require.Equal(t, "retired", row.State)
			}
			require.Equal(t, 1, fixture.closeCalls)
		})
	}
}

func TestRegistrationReconcilesSessionCleanupAfterStorageFailure(t *testing.T) {
	for _, shutdown := range []bool{false, true} {
		name := "retry after recovery"
		if shutdown {
			name = "shutdown while storage is unavailable"
		}
		t.Run(name, func(t *testing.T) {
			m, input, fixture := registrationSessionCleanupFixture(t)
			guard, stop := context.WithTimeout(context.Background(), 5*time.Second)
			defer stop()
			ctx, cancel := context.WithCancel(guard)
			defer cancel()
			closing, release := make(chan struct{}), make(chan struct{})
			releaseClose := sync.OnceFunc(func() { close(release) })
			defer releaseClose()
			fixture.afterClose = func() {
				close(closing)
				<-release
			}

			storageErr := errors.New("fixture could not clear cleanup_pending")
			var failClear atomic.Bool
			failClear.Store(true)
			failed := make(chan struct{})
			notifyFailure := sync.OnceFunc(func() { close(failed) })
			require.NoError(t, m.db.Callback().Update().Before("gorm:update").Register("fixture:fail_cleanup_clear", func(tx *gorm.DB) {
				if tx.Statement.Schema == nil || tx.Statement.Schema.Name != "RegistrationLifecycle" {
					return
				}
				updates, _ := tx.Statement.Dest.(map[string]any)
				pending, ok := updates["cleanup_pending"].(bool)
				if ok && !pending && failClear.Load() {
					tx.AddError(storageErr)
					notifyFailure()
				}
			}))

			finished := make(chan error, 1)
			go func() { finished <- m.DeregisterMcpServerContext(ctx, input.Name) }()
			select {
			case <-closing:
			case <-guard.Done():
				t.Fatal("deregistration did not reach the blocked client close")
			}
			cancel()
			select {
			case err := <-finished:
				require.ErrorIs(t, err, context.Canceled)
			case <-guard.Done():
				t.Fatal("canceled deregistration did not return")
			}
			releaseClose()
			select {
			case <-failed:
			case <-guard.Done():
				t.Fatal("reconciliation did not attempt to clear cleanup_pending")
			}

			if shutdown {
				require.ErrorIs(t, m.ShutdownRegistrations(guard), storageErr)
			} else {
				failClear.Store(false)
				require.NoError(t, m.DeregisterMcpServerContext(guard, input.Name))
				row, err := m.lifecycle(guard, input.Name)
				require.NoError(t, err)
				require.NotNil(t, row)
				require.Equal(t, "retired", row.State)
				require.False(t, row.CleanupPending)
			}
			require.Equal(t, 1, fixture.closeCalls)
		})
	}
}
