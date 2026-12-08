package handlers

import (
	"context"
	"errors"

	"github.com/RomanAgaltsev/flowhand/internal/worker"
)

// SlowLeak asks the dev fixture to hold the requested resources until its owner stops it.
func (c Catalog) SlowLeak(ctx context.Context, hc worker.HandlerContext) (worker.Result, error) {
	var payload struct {
		LeakGoroutines int `json:"leak_goroutines"`
		LeakBytes      int `json:"leak_bytes"`
	}
	if err := hc.Unmarshal(&payload); err != nil {
		return worker.Result{}, err
	}

	if payload.LeakGoroutines < 0 {
		return worker.Result{}, errors.New("negative leak_goroutines")
	}
	if payload.LeakBytes < 0 {
		return worker.Result{}, errors.New("negative leak_bytes")
	}

	if ctx.Err() != nil {
		return worker.Result{}, ctx.Err()
	}

	if err := c.Hold(payload.LeakGoroutines, payload.LeakBytes); err != nil {
		return worker.Result{}, err
	}

	return worker.Result{}, nil
}
