package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/RomanAgaltsev/flowhand/internal/domain/tasks"
)

// TestRunEcho follows one payload through a successful dispatch.
func TestRunEcho(t *testing.T) {
	d := dispatcherFor(t, fixtureSpec("echo", 1, echo))
	res, err := d.Run(t.Context(), fixtureTask("echo", 1))
	if err != nil || string(res.Body) != `{"value":7}` {
		t.Fatalf("echo returned %s, %v", res.Body, err)
	}
}

// TestRunErrors checks the identities of handler and lookup errors returned to the caller.
func TestRunErrors(t *testing.T) {
	cause := errors.New("delivery rejected")
	d := dispatcherFor(t, fixtureSpec("reject", 1, func(context.Context, HandlerContext) (Result, error) {
		return Result{}, fmt.Errorf("send: %w", cause)
	}))
	for name, want := range map[string]error{"reject": cause, "missing": tasks.ErrUnknownHandler} {
		res, err := d.Run(t.Context(), fixtureTask(name, 1))
		if !errors.Is(err, want) || res.Body != nil {
			t.Fatalf("%s returned %q, %v, want %v", name, res.Body, err, want)
		}
	}
}

// panicFixture triggers two kinds of panic before echoing the third attempt.
func panicFixture(ctx context.Context, hc HandlerContext) (Result, error) {
	switch hc.Attempt() {
	case 1:
		panic("broken fixture")
	case 2:
		var counts map[string]int
		counts["report"]++ //nolint:staticcheck // Exercise recovery from a runtime nil-map write.
	}
	return echo(ctx, hc)
}

// TestRunPanic checks the returned panic evidence and reuses the same slot after recovery.
func TestRunPanic(t *testing.T) {
	d := dispatcherFor(t, fixtureSpec("fixture", 1, panicFixture))
	task := fixtureTask("fixture", 9)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for attempt := 1; attempt <= 2; attempt++ {
		task.Attempt = attempt
		res, err := d.Run(ctx, task)
		var detail *PanicError
		if !errors.Is(err, ErrHandlerPanic) || !errors.As(err, &detail) || res.Body != nil {
			t.Fatalf("attempt %d returned %q, %v", attempt, res.Body, err)
		}
		if detail.TaskID != task.ID || detail.Value == nil || !bytes.Contains(detail.Stack, []byte("panicFixture")) {
			t.Fatalf("missing panic evidence for attempt %d: %+v", attempt, detail)
		}
	}
	task.Attempt = 3
	if res, err := d.Run(ctx, task); err != nil || !bytes.Equal(res.Body, task.Payload) {
		t.Fatalf("next invocation on the same slot returned %q, %v", res.Body, err)
	}
}

// TestRunHandlerContext exercises task metadata, payload decoding and the three side channels.
func TestRunHandlerContext(t *testing.T) {
	task := fixtureTask("inspect", 5)
	task.Attempt = 2
	inspect := func(_ context.Context, hc HandlerContext) (Result, error) {
		if hc.TaskID() != task.ID || hc.Attempt() != task.Attempt || hc.HandlerName() != task.Handler {
			t.Errorf("handler saw task %s attempt %d name %q", hc.TaskID(), hc.Attempt(), hc.HandlerName())
		}
		var payload struct{ Value int }
		if err := hc.Unmarshal(&payload); err != nil || payload.Value != 7 {
			t.Errorf("decoded payload %+v, %v", payload, err)
		}
		return Result{}, errors.Join(hc.Heartbeat(), hc.Progress(0.5, "halfway"), hc.ExtendLease(time.Minute))
	}
	d := dispatcherFor(t, fixtureSpec(task.Handler, 1, inspect))
	if _, err := d.Run(t.Context(), task); err != nil {
		t.Fatalf("CE1 side channels returned %v", err)
	}
}

// TestRunCooperativeDeadline checks both sources of the deadline the handler observes.
func TestRunCooperativeDeadline(t *testing.T) {
	for _, parentTimeout := range []time.Duration{2 * fixtureTimeout, time.Second} {
		t.Run(parentTimeout.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				want := start.Add(min(parentTimeout, fixtureTimeout))
				parent, cancel := context.WithTimeout(t.Context(), parentTimeout)
				defer cancel()
				wait := func(ctx context.Context, hc HandlerContext) (Result, error) {
					deadline, ok := ctx.Deadline()
					mirror, hasMirror := hc.Deadline()
					if !ok || !hasMirror || !deadline.Equal(want) || !mirror.Equal(want) {
						return Result{}, fmt.Errorf("handler deadline %v, metadata %v, want %v", deadline, mirror, want)
					}
					<-ctx.Done()
					return Result{}, ctx.Err()
				}
				d := dispatcherFor(t, fixtureSpec("wait", 1, wait))
				_, err := d.Run(parent, fixtureTask("wait", 1))
				if !errors.Is(err, context.DeadlineExceeded) || !time.Now().Equal(want) {
					t.Fatalf("returned %v at %v, want deadline at %v", err, time.Now(), want)
				}
			})
		})
	}
}
