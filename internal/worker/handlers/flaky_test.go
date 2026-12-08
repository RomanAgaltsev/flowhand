package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/RomanAgaltsev/flowhand/internal/worker"
)

// TestFlakyDeterminism checks fixed outcomes across retries and both faults across task IDs.
func TestFlakyDeterminism(t *testing.T) {
	d, err := worker.NewDispatcher(1)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Register(worker.HandlerSpec{Name: "flaky.tester", Fn: Flaky, DefaultTimeout: time.Minute}); err != nil {
		t.Fatal(err)
	}
	run := func(id byte, attempt int, payload string) string {
		t.Helper()
		result, err := d.Run(t.Context(), worker.Task{
			ID: uuid.UUID{15: id}, Handler: "flaky.tester", Attempt: attempt, Payload: []byte(payload),
		})
		switch {
		case err == nil:
			var got struct {
				Success bool `json:"success"`
			}
			if err := json.Unmarshal(result.Body, &got); err != nil || !got.Success {
				t.Fatalf("want success object, got %s (decode error %v)", result.Body, err)
			}
			return "success"
		case errors.Is(err, worker.ErrHandlerPanic):
			return "panic"
		case errors.Is(err, ErrInjectedFailure):
			return "failure"
		default:
			t.Fatalf("ID %d attempt %d: %v", id, attempt, err)
			return ""
		}
	}
	for payload, want := range map[string]string{
		`{}`: "success", `{"panic_ratio":1}`: "panic", `{"fail_ratio":1}`: "failure",
	} {
		if got := run(1, 1, payload); got != want {
			t.Fatalf("payload %s returned %s, want %s", payload, got, want)
		}
	}
	const mixed = `{"fail_ratio":0.5,"panic_ratio":0.5}`
	first := run(1, 1, mixed)
	for attempt := 2; attempt <= 1001; attempt++ {
		if got := run(1, attempt, mixed); got != first {
			t.Fatalf("ID 1 changed from %s to %s on attempt %d", first, got, attempt)
		}
	}
	counts := map[string]int{}
	for id := range 100 {
		counts[run(byte(id), 1, mixed)]++
	}
	if counts["panic"] < 35 || counts["panic"] > 65 || counts["panic"]+counts["failure"] != 100 {
		t.Fatalf("unexpected fixed-corpus distribution: %v", counts)
	}
}

// TestFlakyCancellationAndInputs checks invalid payloads and cancellation during a requested delay.
func TestFlakyCancellationAndInputs(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := registeredHandler(t, "flaky.tester", Flaky)
		for _, payload := range []string{`{"fail_ratio":0.7,"panic_ratio":0.4}`, `{"sleep_ms":-1}`, `{"fail_ratio":-0.1}`, `{"panic_ratio":1.1}`} {
			_, err := d.Run(t.Context(), worker.Task{Handler: "flaky.tester", Payload: []byte(payload)})
			if err == nil || errors.Is(err, ErrInjectedFailure) || errors.Is(err, worker.ErrHandlerPanic) {
				t.Fatalf("payload %s: want validation error, got %v", payload, err)
			}
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		start := time.Now()
		go func() {
			_, err := d.Run(ctx, worker.Task{Handler: "flaky.tester", Payload: []byte(`{"sleep_ms":500}`)})
			done <- err
		}()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("returned before cancellation: %v", err)
		default:
		}
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) || !time.Now().Equal(start) {
				t.Fatalf("delay cancellation: err %v, elapsed %v", err, time.Since(start))
			}
		default:
			t.Fatal("handler is still waiting for its timer")
		}
	})
}

func TestFlakyInputErrors(t *testing.T) {
	d := registeredHandler(t, "flaky.tester", Flaky)
	run := func(payload string) error {
		_, err := d.Run(t.Context(), worker.Task{Handler: "flaky.tester", Payload: []byte(payload)})
		return err
	}
	var typeErr *json.UnmarshalTypeError
	if err := run(`{"fail_ratio":"wrong"}`); !errors.As(err, &typeErr) || errors.Is(err, ErrInjectedFailure) {
		t.Fatalf("wrong ratio type: want decoding error, got %v", err)
	}
	if err := run(`{"sleep_ms":9223372036855}`); err == nil || errors.Is(err, ErrInjectedFailure) || errors.Is(err, worker.ErrHandlerPanic) {
		t.Fatalf("overflowing delay: want input error, got %v", err)
	}
}
