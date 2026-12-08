package worker

import (
	"context"
	"fmt"
	"runtime/debug"

	"github.com/RomanAgaltsev/flowhand/internal/domain/tasks"
)

// Run waits for capacity under ctx and executes one task. The handler timeout
// starts at admission. Run holds the slot until the call finishes and returns
// its result, including a success after the deadline. An unknown handler name
// matches tasks.ErrUnknownHandler. A handler panic returns a *PanicError.
func (d *Dispatcher) Run(ctx context.Context, task Task) (Result, error) {
	spec, exists := d.specs[task.Handler]
	if !exists {
		return Result{}, fmt.Errorf("%w: %s handler not found", tasks.ErrUnknownHandler, task.Handler)
	}
	// 2. If ctx is already canceled, return Result{} and ctx.Err(). Otherwise
	//    select between sending struct{}{} to this name’s channel and receiving from ctx.Done().
	if ctx.Err() != nil {
		return Result{}, ctx.Err()
	}

	select {
	case <-ctx.Done():
		return Result{}, ctx.Err()
	case d.slots[task.Handler] <- struct{}{}:
		defer func() {
			<-d.slots[task.Handler]
		}()
	}

	runCtx, cancel := context.WithTimeout(ctx, spec.DefaultTimeout)
	defer cancel()

	return d.runHandler(runCtx, newHandlerContext(runCtx, task), spec.Fn)
}

// runHandler calls fn on the current goroutine. A panic yields a zero Result
// and a *PanicError with the task ID, panic value and handler stack.
func (d *Dispatcher) runHandler(ctx context.Context, hc HandlerContext, fn Handler) (res Result, err error) {
	defer func() {
		if r := recover(); r != nil {
			res = Result{}
			err = &PanicError{
				TaskID: hc.TaskID(),
				Value:  r,
				Stack:  debug.Stack(),
			}
		}
	}()

	return fn(ctx, hc)
}
