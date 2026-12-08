package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/RomanAgaltsev/flowhand/internal/worker"
)

// DeliverWebhook posts the supplied body and headers to the payload URL.
// A successful delivery returns the HTTP status code and elapsed milliseconds as JSON.
func (c Catalog) DeliverWebhook(ctx context.Context, hc worker.HandlerContext) (worker.Result, error) {
	var payload struct {
		URL     string            `json:"url"`
		Headers map[string]string `json:"headers"`
		Body    json.RawMessage   `json:"body"`
	}
	if err := hc.Unmarshal(&payload); err != nil {
		return worker.Result{}, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, payload.URL, bytes.NewReader(payload.Body))
	if err != nil {
		return worker.Result{}, err
	}

	for k, v := range payload.Headers {
		req.Header.Add(k, v)
	}

	start := time.Now()

	resp, err := c.HTTPClient.Do(req)
	if err != nil {
		return worker.Result{}, err
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			slog.WarnContext(ctx, "close webhook response body", "err", err)
		}
	}()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return worker.Result{}, fmt.Errorf("webhook returned HTTP %d", resp.StatusCode)
	}

	body, err := json.Marshal(struct {
		StatusCode int   `json:"status_code"`
		DurationMS int64 `json:"duration_ms"`
	}{
		StatusCode: resp.StatusCode,
		DurationMS: time.Since(start).Milliseconds(),
	})
	if err != nil {
		return worker.Result{}, err
	}

	return worker.Result{
		Body: body,
	}, nil
}
