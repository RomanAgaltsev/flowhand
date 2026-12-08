package handlers

import (
	"context"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/RomanAgaltsev/flowhand/internal/worker"
)

// TestEmailRetry checks that both attempts reach adapter with the original task ID.
func TestEmailRetry(t *testing.T) {
	var keys []uuid.UUID
	var deliveries []string
	catalog := Catalog{
		SendOnce: func(_ context.Context, key uuid.UUID, to, subject, body string) error {
			if subject != "receipt" || body != "order 7" {
				t.Errorf("inexpected message %q, %q", subject, body)
			}
			if !slices.Contains(keys, key) {
				deliveries = append(deliveries, to)
			}
			keys = append(keys, key)
			return nil
		},
	}
	d, err := worker.NewDispatcher(1)
	if err != nil {
		t.Fatal(err)
	}
	spec := worker.HandlerSpec{
		Name:           "email.send",
		Fn:             catalog.SendEmail,
		DefaultTimeout: time.Minute,
	}
	if err := d.Register(spec); err != nil {
		t.Fatal(err)
	}
	id := uuid.UUID{15: 7}
	task := worker.Task{
		ID:      id,
		Handler: spec.Name,
		Payload: []byte(`{"to":"a@example.test","subject":"receipt","body":"order 7"}`),
	}
	for attempt := 1; attempt <= 2; attempt++ {
		task.Attempt = attempt
		if _, err := d.Run(t.Context(), task); err != nil {
			t.Fatalf("attempt %d: %v", attempt, err)
		}
	}
	if !slices.Equal(keys, []uuid.UUID{id, id}) || !slices.Equal(deliveries, []string{"a@example.test"}) {
		t.Fatalf("adapter keys %v, deliveries %v", keys, deliveries)
	}
}
