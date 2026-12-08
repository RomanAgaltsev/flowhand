package worker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"uuid"
)

func TestRunSlotOwnership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := fixtureTask("report.build", 1)
		b := fixtureTask(a.Handler, 2)
		c := fixtureTask(a.Handler, 3)
		gate := make(chan struct{})
		releaseA := sync.OnceFunc(func() { close(gate) })
		defer releaseA()
		entered := make(chan uuid.UUID, 3)
		startedA := make(chan context.Context, 1)
		fn := func(ctx context.Context, hc HandlerContext) (Result, error) {
			entered <- hc.TaskID()
			switch hc.TaskID() {
			case a.ID:
				startedA <- ctx
				<-gate // deliberately ignore the deadline until the test releases A
				return Result{Body: []byte(`"late success"`)}, nil
			case c.ID:
				deadline, ok := ctx.Deadline()
				if !ok || !deadline.Equal(time.Now().Add(fixtureTimeout)) {
					return Result{}, errors.New("C lost execution time in the queue")
				}
				return Result{Body: []byte(`"C"`)}, nil
			default:
				return Result{}, errors.New("B entered the handler")
			}
		}
		d := dispatcherFor(t, fixtureSpec(a.Handler, 1, fn))
		aDone := runAsync(t.Context(), d, a)
		aCtx := <-startedA
		if first := <-entered; first != a.ID {
			t.Fatalf("first entry %s, want A", first)
		}
		bCtx, cancelB := context.WithCancel(t.Context())
		defer cancelB()
		bDone := runAsync(bCtx, d, b)
		cDone := runAsync(t.Context(), d, c)
		synctest.Wait()
		time.Sleep(fixtureTimeout)
		synctest.Wait()
		if !errors.Is(aCtx.Err(), context.DeadlineExceeded) {
			t.Fatalf("A at its deadline: %v", aCtx.Err())
		}
		cancelB()
		synctest.Wait()
		select {
		case reply := <-bDone:
			if !errors.Is(reply.err, context.Canceled) || reply.result.Body != nil {
				t.Fatalf("canceled B returned %+v", reply)
			}
		default:
			t.Fatal("B still waiting after cancellation")
		}
		select {
		case <-aDone:
			t.Fatal("A returned while its handler was blocked")
		default:
		}
		if len(entered) != 0 {
			t.Fatal("another handler entered before A finished")
		}
		releaseA()
		if reply := <-aDone; reply.err != nil || string(reply.result.Body) != `"late success"` {
			t.Fatalf("A returned %+v", reply)
		}
		if reply := <-cDone; reply.err != nil || string(reply.result.Body) != `"C"` {
			t.Fatalf("C returned %+v", reply)
		}
		if len(entered) != 1 || <-entered != c.ID {
			t.Fatal("expected exactly one later entry, from C")
		}
	})
}

func TestRunPerHandlerCap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const calls = 7
		entered := make(chan struct{}, calls) // one observation per report
		release := make(chan struct{})
		defer close(release)
		report := func(ctx context.Context, hc HandlerContext) (Result, error) {
			entered <- struct{}{}
			<-release
			return echo(ctx, hc)
		}
		d := dispatcherFor(t, fixtureSpec("report.build", 2, report), fixtureSpec("webhook.deliver", 20, echo))
		var reports []<-chan runReply
		for id := range calls {
			reports = append(reports, runAsync(t.Context(), d, fixtureTask("report.build", byte(id))))
		}
		synctest.Wait()
		webhook := runAsync(t.Context(), d, fixtureTask("webhook.deliver", 8))
		synctest.Wait()
		select {
		case reply := <-webhook:
			if reply.err != nil {
				t.Fatal(reply.err)
			}
		default:
			t.Fatal("an independently dispatched webhook waited on report capacity")
		}
		for finished := range calls {
			synctest.Wait()
			active := len(entered) - finished
			if want := min(2, calls-finished); active != want {
				t.Fatalf("after %d releases: %d active report handlers, want %d", finished, active, want)
			}
			release <- struct{}{}
		}
		for _, done := range reports {
			if reply := <-done; reply.err != nil {
				t.Fatal(reply.err)
			}
		}
	})
}
