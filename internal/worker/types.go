// Package worker dispatches task attempts to registered handlers.
package worker

import (
	"context"
	"time"
	"uuid"
)

// Task carries the inputs for one handler invocation.
type Task struct {
	ID      uuid.UUID
	Handler string
	Payload []byte // read-only JSON during this invocation
	Attempt int    // 1-based
}

// Result holds the handler's optional JSON output.
type Result struct {
	Body []byte
}

// Handler executes one attempt with its deadline and task metadata.
type Handler func(context.Context, HandlerContext) (Result, error)

// HandlerContext gives a handler its inputs and a way to report on its attempt.
type HandlerContext interface {
	// Payload returns the read-only JSON for this invocation.
	Payload() []byte
	// Unmarshal decodes the payload into v, which must be a non-nil pointer.
	Unmarshal(v any) error
	// Heartbeat signals that the attempt is still running.
	Heartbeat() error
	// Progress reports a fraction from zero to one and a message.
	Progress(pct float64, msg string) error
	// ExtendLease requests more time on the current lease.
	ExtendLease(d time.Duration) error
	// TaskID identifies the task across all of its attempts.
	TaskID() uuid.UUID
	// Attempt returns the one-based attempt number.
	Attempt() int
	// HandlerName returns the name used to dispatch the task.
	HandlerName() string
	// Deadline reports when the invocation context expires, if it has a deadline.
	Deadline() (time.Time, bool)
}

// HandlerSpec associates a dispatch name with its function and execution settings.
type HandlerSpec struct {
	Name               string
	Fn                 Handler
	PayloadSchema      []byte
	DefaultTimeout     time.Duration
	DefaultMaxAttempts int
	RateLimitBucket    string
	IdempotencyTTL     time.Duration
	ConcurrencyCap     int
}
