package cli

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"uuid"
)

type localOutbox struct{ messages sync.Map }

func (o *localOutbox) sendOnce(ctx context.Context, id uuid.UUID, to, subject, body string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	message := struct{ To, Subject, Body string }{to, subject, body}
	o.messages.LoadOrStore(id, message)
	return nil
}

func localReportChunk(ctx context.Context, reportID string, dateRange json.RawMessage, index int) (float64, bool, error) {
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}
	const chunks = 2
	if index < 0 || index >= chunks {
		return 0, false, errors.New("report chunk index out of range")
	}
	slog.InfoContext(ctx, "local report chunk", "report_id", reportID, "date_range", string(dateRange), "chunk", index)
	return float64(index+1) / chunks, index+1 == chunks, nil
}

type leakFixture struct {
	mu       sync.Mutex
	stop     chan struct{}
	wg       sync.WaitGroup
	retained []byte
	held     bool
	closed   bool
}

func (f *leakFixture) hold(goroutines, bytes int) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed || f.held || goroutines < 0 || goroutines > 1 || bytes < 0 || bytes > 64<<10 {
		return errors.New("dev fixture closed or outside its resource budget")
	}
	if goroutines == 0 && bytes == 0 {
		return nil
	}
	f.held = true
	f.retained = make([]byte, bytes)
	if goroutines == 1 {
		f.wg.Go(func() { <-f.stop })
	}
	return nil
}

func (f *leakFixture) close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return
	}
	f.closed = true
	close(f.stop)
	f.wg.Wait()
	f.retained = nil
}
