// internal/worker/handlers/flaky.go
package handlers

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"time"

	"github.com/RomanAgaltsev/flowhand/internal/worker"
)

// ErrInjectedFailure identifies the ordinary failure requested by a flaky test task.
var ErrInjectedFailure = errors.New("injected handler failure")

// Flaky waits for the requested delay and returns a JSON success, returns
// ErrInjectedFailure, or panics. The same task ID and payload repeat the outcome.
func Flaky(ctx context.Context, hc worker.HandlerContext) (worker.Result, error) {
	var payload struct {
		FailRatio  float64 `json:"fail_ratio"`
		PanicRatio float64 `json:"panic_ratio"`
		SleepMS    int     `json:"sleep_ms"`
	}
	if err := hc.Unmarshal(&payload); err != nil {
		return worker.Result{}, err
	}

	if payload.FailRatio < 0 || payload.FailRatio > 1 {
		return worker.Result{}, errors.New("fail ratio outside [0, 1]")
	}
	if payload.PanicRatio < 0 || payload.PanicRatio > 1 {
		return worker.Result{}, errors.New("panic ratio outside [0, 1]")
	}
	if payload.FailRatio+payload.PanicRatio > 1 {
		return worker.Result{}, errors.New("fault ratios must sum to at most one")
	}

	if payload.SleepMS < 0 || int64(payload.SleepMS) > math.MaxInt64/int64(time.Millisecond) {
		return worker.Result{}, errors.New("sleep_ms outside supported range")
	}
	if err := ctx.Err(); err != nil {
		return worker.Result{}, err
	}
	if payload.SleepMS > 0 {
		timer := time.NewTimer(time.Duration(payload.SleepMS) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return worker.Result{}, ctx.Err()
		case <-timer.C:
		}
	}

	id := hc.TaskID()
	hash := sha256.Sum256(id[:])

	var dig uint16
	if _, err := binary.Decode(hash[:], binary.BigEndian, &dig); err != nil {
		return worker.Result{}, err
	}

	draw := float64(dig) / 65536

	if draw < payload.PanicRatio {
		panic("draw < panic_ratio")
	}
	if draw < payload.PanicRatio+payload.FailRatio {
		return worker.Result{}, ErrInjectedFailure
	}

	return worker.Result{Body: []byte(`{"success":true}`)}, nil
}
