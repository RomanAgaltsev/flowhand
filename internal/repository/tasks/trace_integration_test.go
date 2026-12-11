//go:build integration

package tasks_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	repotasks "github.com/RomanAgaltsev/flowhand/internal/repository/tasks"
	"github.com/RomanAgaltsev/flowhand/internal/storage/txmgr"
	"github.com/RomanAgaltsev/flowhand/internal/testutil/pgtest"
	"github.com/RomanAgaltsev/flowhand/internal/transport/dispatch"
)

func TestSubmitTraceRoundTrip(t *testing.T) {
	pool := pgtest.Postgres(t)
	repo := repotasks.New(txmgr.New(pool))
	spans := tracetest.NewSpanRecorder()
	tr := sdk.NewTracerProvider(sdk.WithSpanProcessor(spans)).Tracer("db")
	state, err := trace.ParseTraceState("vendor=abc")
	require.NoError(t, err)
	ctx, span := tr.Start(t.Context(), "submit")
	defer span.End()
	ctx = trace.ContextWithSpanContext(ctx, span.SpanContext().WithTraceState(state))
	task := submitted(t, []byte(`{}`))
	require.NoError(t, repo.Insert(ctx, task, nil))
	var parent, stored string
	require.NoError(t, pool.QueryRow(ctx, "SELECT traceparent,tracestate FROM tasks WHERE id=$1", task.ID()).Scan(&parent, &stored))
	require.Equal(t, "vendor=abc", stored)
	_, claim := dispatch.StartDispatch(t.Context(), tr, map[string]string{"traceparent": parent, "tracestate": stored})
	claim.End()
	got := spans.Ended()[0]
	require.Equal(t, span.SpanContext().TraceID(), got.SpanContext().TraceID())
	require.Equal(t, span.SpanContext().SpanID(), got.Parent().SpanID())
	_, err = pool.Exec(ctx, "UPDATE tasks SET status='succeeded' WHERE id=$1", task.ID())
	require.NoError(t, err)
	var archivedParent, archivedState string
	require.NoError(t, pool.QueryRow(ctx, "SELECT traceparent,tracestate FROM tasks_archive WHERE id=$1", task.ID()).Scan(&archivedParent, &archivedState))
	require.Equal(t, parent, archivedParent)
	require.Equal(t, stored, archivedState)
	historical := submitted(t, []byte(`{}`))
	require.NoError(t, repo.Insert(t.Context(), historical, nil))
	var bothNull bool
	require.NoError(t, pool.QueryRow(ctx, "SELECT traceparent IS NULL AND tracestate IS NULL FROM tasks WHERE id=$1", historical.ID()).Scan(&bothNull))
	require.True(t, bothNull)
}
