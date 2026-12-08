package handlers

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/RomanAgaltsev/flowhand/internal/worker"
)

type reportRecorder struct {
	worker.HandlerContext
	events        []string
	fractions     []float64
	afterProgress func()
}

// Heartbeat records when the handler reports that the attempt is alive.
func (r *reportRecorder) Heartbeat() error {
	r.events = append(r.events, "heartbeat")
	return nil
}

// Progress records one completed fraction before the test may cancel the parent.
func (r *reportRecorder) Progress(pct float64, msg string) error {
	if msg == "" {
		return errors.New("empty report progress message")
	}
	r.events = append(r.events, "progress")
	r.fractions = append(r.fractions, pct)
	r.afterProgress()
	return nil
}

// TestReportCancellation checks which chunks and signals occur on cancellation and completion.
func TestReportCancellation(t *testing.T) {
	for _, cancelEarly := range []bool{true, false} {
		ctx, cancel := context.WithCancel(t.Context())
		var chunks []int
		r := &reportRecorder{afterProgress: func() {}}
		if cancelEarly {
			r.afterProgress = cancel
		}
		catalog := Catalog{BuildChunk: func(_ context.Context, id string, dates json.RawMessage, index int) (float64, bool, error) {
			chunks = append(chunks, index)
			if id != "r7" || string(dates) != `[1,2]` || index > 1 {
				return 0, false, errors.New("unexpected report input or chunk")
			}
			return float64(index+1) / 2, index == 1, nil
		}}
		d := registeredHandler(t, "report.build", func(ctx context.Context, hc worker.HandlerContext) (worker.Result, error) {
			r.HandlerContext = hc
			return catalog.BuildReport(ctx, r)
		})
		payload := []byte(`{"report_id":"r7","date_range":[1,2]}`)
		_, err := d.Run(ctx, worker.Task{Handler: "report.build", Payload: payload})
		cancel()
		wantChunks, wantEvents, wantFractions := []int{0, 1}, []string{"heartbeat", "progress", "heartbeat", "progress"}, []float64{0.5, 1}
		var wantErr error
		if cancelEarly {
			wantChunks, wantEvents, wantFractions = wantChunks[:1], wantEvents[:2], wantFractions[:1]
			wantErr = context.Canceled
		}
		if !errors.Is(err, wantErr) || !slices.Equal(chunks, wantChunks) || !slices.Equal(r.events, wantEvents) || !slices.Equal(r.fractions, wantFractions) {
			t.Fatalf("cancel after first chunk=%t: chunks %v, signals %v, fractions %v, err %v", cancelEarly, chunks, r.events, r.fractions, err)
		}
	}
}
