package worker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
)

type runReply struct {
	result Result
	err    error
}

// runAsync starts one caller and delivers its reply even if the test has stopped waiting.
func runAsync(ctx context.Context, d *Dispatcher, task Task) <-chan runReply {
	done := make(chan runReply, 1)
	go func() {
		res, err := d.Run(ctx, task)
		done <- runReply{res, err}
	}()
	return done
}

// TestRunCanceledWaiter checks that canceling a queued call leaves the owner's slot alone.
func TestRunCanceledWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		release := sync.OnceFunc(func() { close(gate) })
		defer release()
		entered := make(chan struct{}, 2)
		fn := func(context.Context, HandlerContext) (Result, error) {
			entered <- struct{}{}
			<-gate
			return Result{}, nil
		}
		d := dispatcherFor(t, fixtureSpec("report.build", 1, fn))
		owner := runAsync(t.Context(), d, fixtureTask("report.build", 1))
		synctest.Wait()
		if len(entered) != 1 {
			t.Fatal("the first call never entered the handler")
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		waiter := runAsync(ctx, d, fixtureTask("report.build", 2))
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case reply := <-waiter:
			if !errors.Is(reply.err, context.Canceled) || len(entered) != 1 {
				t.Fatalf("canceled waiter: error %v, handler entries %d", reply.err, len(entered))
			}
		default:
			t.Fatal("the waiter did not return while the owner held the slot")
		}
		release()
		if reply := <-owner; reply.err != nil {
			t.Fatalf("owner: %v", reply.err)
		}
	})
}
