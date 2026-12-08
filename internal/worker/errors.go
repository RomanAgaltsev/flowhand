package worker

import (
	"errors"
	"fmt"
	"uuid"
)

// ErrHandlerPanic identifies a recovered panic in a handler invocation.
var ErrHandlerPanic = errors.New("handler panic")

// PanicError records the task, panic and handler stack at recovery.
type PanicError struct {
	TaskID uuid.UUID
	Value  any
	Stack  []byte
}

// Error identifies the task and includes its panic value in the error message.
func (e *PanicError) Error() string {
	return fmt.Sprintf("handler panic for task %s: %v", e.TaskID, e.Value)
}

// Unwrap exposes ErrHandlerPanic to errors.Is.
func (e *PanicError) Unwrap() error { return ErrHandlerPanic }
