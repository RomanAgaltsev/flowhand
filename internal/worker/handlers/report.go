package handlers

import (
	"context"
	"encoding/json"

	"github.com/RomanAgaltsev/flowhand/internal/worker"
)

// BuildReport builds a report in chunks and emits a heartbeat and progress after each one.
// Cancellation or a failed chunk or progress signal ends the attempt with an error.
func (c Catalog) BuildReport(ctx context.Context, hc worker.HandlerContext) (worker.Result, error) {
	var payload struct {
		ReportID  string          `json:"report_id"`
		DateRange json.RawMessage `json:"date_range"`
	}
	if err := hc.Unmarshal(&payload); err != nil {
		return worker.Result{}, err
	}

	index := 0
	for ctx.Err() == nil {
		pct, last, err := c.BuildChunk(ctx, payload.ReportID, payload.DateRange, index)
		if err != nil {
			return worker.Result{}, err
		}

		err = hc.Heartbeat()
		if err != nil {
			return worker.Result{}, err
		}

		err = hc.Progress(pct, "progress")
		if err != nil {
			return worker.Result{}, err
		}

		if last {
			return worker.Result{}, nil
		}

		index++
	}

	return worker.Result{}, ctx.Err()
}
