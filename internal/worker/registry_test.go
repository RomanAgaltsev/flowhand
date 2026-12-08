package worker

import (
	"context"
	"testing"
	"time"
	"uuid"
)

const fixtureTimeout = time.Minute

// echo returns the raw payload so a test can see what reached the handler.
func echo(_ context.Context, hc HandlerContext) (Result, error) {
	return Result{Body: hc.Payload()}, nil
}

// fixtureSpec supplies a valid timeout for a test registration.
func fixtureSpec(name string, cap int, fn Handler) HandlerSpec {
	return HandlerSpec{Name: name, Fn: fn, ConcurrencyCap: cap, DefaultTimeout: fixtureTimeout}
}

// fixtureTask builds a first attempt with a recognizable ID and JSON payload.
func fixtureTask(name string, id byte) Task {
	return Task{ID: uuid.UUID{15: id}, Handler: name, Attempt: 1, Payload: []byte(`{"value":7}`)}
}

// dispatcherFor registers the test handlers with a default cap of four.
func dispatcherFor(t *testing.T, specs ...HandlerSpec) *Dispatcher {
	t.Helper()
	d, err := NewDispatcher(4)
	if err != nil {
		t.Fatal(err)
	}
	for _, spec := range specs {
		if err := d.Register(spec); err != nil {
			t.Fatalf("register %q: %v", spec.Name, err)
		}
	}
	return d
}

// TestRegistry checks cap inheritance, slot creation and rejection without a partial write.
func TestRegistry(t *testing.T) {
	originalCalls := 0
	original := func(context.Context, HandlerContext) (Result, error) {
		originalCalls++
		return Result{}, nil
	}
	replacement := func(context.Context, HandlerContext) (Result, error) {
		t.Error("duplicate registration installed its replacement function")
		return Result{}, nil
	}
	const spacedName = " Echo "
	d := dispatcherFor(t, fixtureSpec("report.build", 2, original), fixtureSpec("email.send", 0, original), fixtureSpec(spacedName, 1, original))
	for name, want := range map[string]int{"report.build": 2, "email.send": 4, spacedName: 1} {
		spec, ok := d.Lookup(name)
		if !ok || spec.ConcurrencyCap != want || !d.Has(name) {
			t.Fatalf("lookup %q: cap %d, found %t, want %d", name, spec.ConcurrencyCap, ok, want)
		}
		if slots := d.slots[name]; cap(slots) != want || len(slots) != 0 {
			t.Fatalf("%s has %d occupied slots and capacity %d, want 0 and %d", name, len(slots), cap(slots), want)
		}
	}
	originalSlots := d.slots["report.build"]
	if _, ok := d.Lookup("missing"); ok || d.Has("missing") || d.Has("Echo") {
		t.Fatal("lookup found an unregistered spelling")
	}
	for _, spec := range []HandlerSpec{
		fixtureSpec("report.build", 1, replacement), fixtureSpec("", 1, echo),
		fixtureSpec("nil", 1, nil), fixtureSpec("negative", -1, echo),
		{Name: "zero-timeout", Fn: echo},
		{Name: "negative-timeout", Fn: echo, DefaultTimeout: -time.Second},
	} {
		if err := d.Register(spec); err == nil {
			t.Fatalf("accepted invalid registration %q", spec.Name)
		}
		if spec.Name != "report.build" {
			_, hasSlots := d.slots[spec.Name]
			if d.Has(spec.Name) || hasSlots {
				t.Fatalf("rejected name %q still has a spec or slot channel", spec.Name)
			}
		}
	}
	spec, _ := d.Lookup("report.build")
	if originalCalls != 0 || spec.ConcurrencyCap != 2 || d.slots["report.build"] != originalSlots || spec.Fn == nil {
		t.Fatal("registration invoked a handler or changed the original settings or slots")
	}
	// Both test functions ignore the handler context, so this probe can run before implementing dispatch.
	if _, err := spec.Fn(t.Context(), nil); err != nil || originalCalls != 1 {
		t.Fatalf("stored function: calls to original=%d, err=%v", originalCalls, err)
	}
}
