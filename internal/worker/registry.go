package worker

import (
	"errors"
	"fmt"
)

// Dispatcher runs registered handlers subject to their per-name concurrency limits.
type Dispatcher struct {
	defaultCap int
	specs      map[string]HandlerSpec
	slots      map[string]chan struct{}
}

// NewDispatcher returns an empty dispatcher. Its default concurrency cap must be positive.
func NewDispatcher(defaulCap int) (*Dispatcher, error) {
	if defaulCap < 1 {
		return nil, errors.New("worker default cap must be positive")
	}
	return &Dispatcher{
		defaultCap: defaulCap,
		specs:      make(map[string]HandlerSpec),
		slots:      make(map[string]chan struct{}),
	}, nil
}

// Register adds a handler under a unique, nonempty name at startup.
// It requires a non-nil function, a positive timeout and a nonnegative cap.
// A zero cap uses the dispatcher default. On error the registry keeps its prior state.
func (d *Dispatcher) Register(spec HandlerSpec) error {
	if spec.Name == "" {
		return errors.New("handler name is required")
	}
	if spec.Fn == nil {
		return errors.New("handler function is required")
	}
	if spec.DefaultTimeout <= 0 {
		return errors.New("handler default timeout must be positive")
	}
	if spec.ConcurrencyCap < 0 {
		return errors.New("handler concurrency cap must be nonnegative")
	}
	if _, exists := d.specs[spec.Name]; exists {
		return fmt.Errorf("handler with %s name has already registered", spec.Name)
	}
	if spec.ConcurrencyCap == 0 {
		spec.ConcurrencyCap = d.defaultCap
	}

	d.specs[spec.Name] = spec
	d.slots[spec.Name] = make(chan struct{}, spec.ConcurrencyCap)

	return nil
}

// Lookup returns the spec with its effective cap and reports whether the name is registered.
func (d *Dispatcher) Lookup(name string) (HandlerSpec, bool) {
	spec, ok := d.specs[name]
	return spec, ok
}

// Has reports whether the dispatcher accepts tasks with this handler name.
func (d *Dispatcher) Has(name string) bool {
	_, ok := d.Lookup(name)
	return ok
}
