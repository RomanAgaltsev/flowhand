package handlers

import (
	"context"

	"github.com/RomanAgaltsev/flowhand/internal/worker"
)

// SendEmail submits a message for delivery. Every retry of a task uses the same delivery key.
func (c Catalog) SendEmail(ctx context.Context, hc worker.HandlerContext) (worker.Result, error) {
	var payload struct {
		To      string `json:"to"`
		Subject string `json:"subject"`
		Body    string `json:"body"`
	}
	if err := hc.Unmarshal(&payload); err != nil {
		return worker.Result{}, err
	}

	if err := c.SendOnce(ctx, hc.TaskID(), payload.To, payload.Subject, payload.Body); err != nil {
		return worker.Result{}, err
	}

	return worker.Result{}, nil
}
