// Package handlers provides the task handlers that ship with Flowhand.
package handlers

import (
	"context"
	"encoding/json"
	"net/http"
	"uuid"
)

// Catalog holds the adapters used by the worker's registered handlers.
// Adapters shared by concurrent calls must support that use.
type Catalog struct {
	HTTPClient *http.Client
	// SendOnce deduplicates deliveries by task ID across attempts.
	SendOnce func(ctx context.Context, key uuid.UUID, to, subject, body string) error
	// BuildChunk peocessed one zero-based chunk and reports the fraction complete and whether it was last.
	BuildChunk func(ctx context.Context, reportID string, dateRange json.RawMessage, index int) (pct float64, last bool, err error)
	// Hold retains resources within the dev fixture’s budget until its owner stops the fixture.
	Hold func(goroutines, bytes int) error
}
