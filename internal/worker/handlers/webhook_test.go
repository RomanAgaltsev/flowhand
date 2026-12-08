package handlers

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/RomanAgaltsev/flowhand/internal/worker"
)

type transportFunc func(*http.Request) (*http.Response, error)

// RoundTrip hands the request to the test's in-memory endpoint.
func (f transportFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

type observedBody struct {
	io.Reader
	closed bool
}

// Close records that the handler released the response body.
func (b *observedBody) Close() error {
	b.closed = true
	return nil
}

// TestWebhookDelivery exercises the outgoing request and response cleanup on success and rejection.
func TestWebhookDelivery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const url = "https://receiver.example.test/events"
		for _, status := range []int{http.StatusAccepted, http.StatusBadGateway} {
			body := &observedBody{Reader: strings.NewReader("")}
			calls := 0
			deadline := time.Now().Add(time.Minute)
			client := &http.Client{Transport: transportFunc(func(req *http.Request) (*http.Response, error) {
				calls++
				raw, err := io.ReadAll(req.Body)
				if closeErr := req.Body.Close(); closeErr != nil {
					t.Errorf("close webhook request body: %v", closeErr)
				}
				if err != nil || string(raw) != `{"order":7}` || req.URL.String() != url || req.Method != http.MethodPost || req.Header.Get("X-Event") != "created" {
					t.Errorf("unexpected request: %s %s header=%q body=%s err=%v", req.Method, req.URL, req.Header.Get("X-Event"), raw, err)
				}
				if got, ok := req.Context().Deadline(); !ok || !got.Equal(deadline) {
					t.Errorf("request deadline %v, want %v", got, deadline)
				}
				time.Sleep(3 * time.Millisecond)
				return &http.Response{StatusCode: status, Body: body}, nil
			})}
			d := registeredHandler(t, "webhook.deliver", (Catalog{HTTPClient: client}).DeliverWebhook)
			payload := `{"url":"https://receiver.example.test/events","headers":{"X-Event":"created"},"body":{"order":7}}`
			result, err := d.Run(t.Context(), worker.Task{Handler: "webhook.deliver", Payload: []byte(payload)})
			if calls != 1 || !body.closed {
				t.Fatalf("status %d: calls=%d, response closed=%t", status, calls, body.closed)
			}
			if status != http.StatusAccepted {
				if err == nil {
					t.Fatal("upstream rejection reported success")
				}
				continue
			}
			var got map[string]int
			if err != nil || json.Unmarshal(result.Body, &got) != nil || got["status_code"] != 202 || got["duration_ms"] != 3 {
				t.Fatalf("delivery returned %s, %v; want status 202 and duration 3 ms", result.Body, err)
			}
		}
	})
}
