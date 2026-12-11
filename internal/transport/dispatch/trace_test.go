// internal/transport/dispatch/trace_test.go
package dispatch

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

func TestDispatchTraceParents(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	tracer := sdk.NewTracerProvider(sdk.WithSpanProcessor(spans)).Tracer("exercise")
	r := recorder()
	s := NewServer(r, r, IgnoreReady)
	ctx, a, b := peers(t, s)
	conn, connSpan := tracer.Start(ctx, "connection")
	defer connSpan.End()
	done := make(chan error, 1)
	go func() {
		done <- RunWorker(conn, a, b, "W", []string{"echo"}, 1, 0, WithTrace(tracer, func(context.Context, DispatchTaskMsg) ResultMsg { return ResultMsg{Success: true} }))
	}()
	var want []trace.SpanContext
	for i := range 3 {
		m := nextTask()
		if i < 2 {
			submit, submitSpan := tracer.Start(ctx, "submit")
			claim, claimSpan := StartDispatch(ctx, tracer, Carrier(submit))
			m.TraceContext = Carrier(claim)
			want = append(want, claimSpan.SpanContext())
			claimSpan.End()
			submitSpan.End()
		}
		require.Eventually(t, func() bool { return s.Dispatch("W", m) == nil }, time.Second, time.Millisecond)
		require.Equal(t, m.Key, receive(t, ctx, r.results).msg.Key)
	}
	require.NoError(t, s.Drain("W"))
	require.NoError(t, receive(t, ctx, done))
	var handlers []sdk.ReadOnlySpan
	for _, span := range spans.Ended() {
		if span.Name() == "handler" {
			handlers = append(handlers, span)
		}
	}
	require.Len(t, handlers, 3)
	for i, parent := range want {
		require.Equal(t, parent.TraceID(), handlers[i].SpanContext().TraceID())
		require.Equal(t, parent.SpanID(), handlers[i].Parent().SpanID())
	}
	require.NotEqual(t, want[0].TraceID(), want[1].TraceID())
	require.False(t, handlers[2].Parent().IsValid())
}
