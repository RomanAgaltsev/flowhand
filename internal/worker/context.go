package worker

import (
	"context"
	"encoding/json"
	"time"
	"uuid"
)

type handlerContext struct {
	ctx  context.Context
	task Task
}

var _ HandlerContext = (*handlerContext)(nil)

// newHandlerContext pairs one task with the context its handler receives.
func newHandlerContext(ctx context.Context, task Task) *handlerContext {
	return &handlerContext{ctx: ctx, task: task}
}

// Payload returns the task's read-only JSON bytes.
func (hc *handlerContext) Payload() []byte { return hc.task.Payload }

// Unmarshal decodes the task payload and returns any JSON decoding error.
func (hc *handlerContext) Unmarshal(v any) error { return json.Unmarshal(hc.task.Payload, v) }

// TaskID returns the ID shared by all attempts of this task.
func (hc *handlerContext) TaskID() uuid.UUID { return hc.task.ID }

// Attempt returns this invocation's one-based attempt number.
func (hc *handlerContext) Attempt() int { return hc.task.Attempt }

// HandlerName returns the task's registry key.
func (hc *handlerContext) HandlerName() string { return hc.task.Handler }

// Deadline reports the deadline os the context passed to the handler.
func (hc *handlerContext) Deadline() (time.Time, bool) { return hc.ctx.Deadline() }

// Heartbeat acknowledges the progress update locally and returns nil.
func (*handlerContext) Heartbeat() error { return nil }

// Progress acknowledges the progress update locally and returns nil.
func (*handlerContext) Progress(float64, string) error { return nil }

// ExtendLease acknowledges the request locally and returns nil.
func (*handlerContext) ExtendLease(time.Duration) error { return nil }
