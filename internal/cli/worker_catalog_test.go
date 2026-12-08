package cli

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"
	"uuid"

	"github.com/RomanAgaltsev/flowhand/internal/worker"
	"github.com/RomanAgaltsev/flowhand/internal/worker/handlers"
)

type catalogTransport struct{ err error }

// RoundTrip identifies the webhook binding without opening a network connection.
func (c catalogTransport) RoundTrip(*http.Request) (*http.Response, error) { return nil, c.err }

// TestWorkerCatalog dispatches each wire name to its expected adapter in both dev settings.
func TestWorkerCatalog(t *testing.T) {
	webhookErr, reportErr := errors.New("webhook adapter"), errors.New("report adapter")
	emailErr, holdErr := errors.New("email adapter"), errors.New("hold adapter")
	catalog := handlers.Catalog{
		HTTPClient: &http.Client{Transport: catalogTransport{webhookErr}},
		BuildChunk: func(context.Context, string, json.RawMessage, int) (float64, bool, error) { return 0, false, reportErr },
		SendOnce:   func(context.Context, uuid.UUID, string, string, string) error { return emailErr },
		Hold:       func(int, int) error { return holdErr },
	}
	cases := []struct {
		name    string
		cap     int
		payload string
		wantErr error
	}{
		{"webhook.deliver", 20, `{"url":"https://receiver.example.test","body":{}}`, webhookErr},
		{"report.build", 2, `{"report_id":"r7","date_range":[1,2]}`, reportErr},
		{"email.send", 0, `{"to":"a@example.test","subject":"receipt","body":"order 7"}`, emailErr},
		{"flaky.tester", 0, `{"fail_ratio":1}`, handlers.ErrInjectedFailure},
		{"slow.leak", 0, `{"leak_goroutines":1,"leak_bytes":64}`, holdErr},
	}
	var specs []worker.HandlerSpec
	for _, tc := range cases {
		specs = append(specs, worker.HandlerSpec{Name: tc.name, DefaultTimeout: time.Minute, ConcurrencyCap: tc.cap})
	}
	for _, devOnly := range []bool{false, true} {
		d, err := newWorkerDispatcher(4, devOnly, specs, catalog)
		if err != nil {
			t.Fatal(err)
		}
		for _, tc := range cases {
			spec, found := d.Lookup(tc.name)
			wantFound := tc.name != "slow.leak" || devOnly
			if found != wantFound {
				t.Fatalf("dev_only=%t: lookup %s found=%t, want %t", devOnly, tc.name, found, wantFound)
			}
			if !found {
				continue
			}
			wantCap := tc.cap
			if wantCap == 0 {
				wantCap = 4
			}
			if spec.ConcurrencyCap != wantCap {
				t.Fatalf("%s cap %d, want %d", tc.name, spec.ConcurrencyCap, wantCap)
			}
			_, err := d.Run(t.Context(), worker.Task{Handler: tc.name, Payload: []byte(tc.payload)})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("dev_only=%t: %s reached %v, want %v", devOnly, tc.name, err, tc.wantErr)
			}
		}
	}
}
