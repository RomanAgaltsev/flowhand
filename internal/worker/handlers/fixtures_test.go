package handlers

import (
	"testing"
	"time"

	"github.com/RomanAgaltsev/flowhand/internal/worker"
)

// registeredHandler returns a dispatcher with one slot for supplied handler.
func registeredHandler(t *testing.T, name string, fn worker.Handler) *worker.Dispatcher {
	t.Helper()
	d, err := worker.NewDispatcher(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Register(worker.HandlerSpec{Name: name, Fn: fn, DefaultTimeout: time.Minute}); err != nil {
		t.Fatal(err)
	}
	return d
}
