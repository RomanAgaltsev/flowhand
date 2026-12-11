package dispatch

import (
	"context"

	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Carrier injects the current W3C span context into a new message carrier.
func Carrier(ctx context.Context) map[string]string {
	out := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, out)
	return out
}

// StartDispatch starts a dispatch span from the submit carrier saved with a claim.
func StartDispatch(ctx context.Context, tracer trace.Tracer, saved map[string]string) (context.Context, trace.Span) {
	base := trace.ContextWithSpanContext(ctx, trace.SpanContext{})
	parent := propagation.TraceContext{}.Extract(base, propagation.MapCarrier(saved))
	return tracer.Start(parent, "dispatch")
}

// handlerContext starts the handler span under this task’s wire parent and retains session cancellation.
func handlerContext(ctx context.Context, tracer trace.Tracer, m DispatchTaskMsg) (context.Context, trace.Span) {
	base := trace.ContextWithSpanContext(ctx, trace.SpanContext{})
	parent := propagation.TraceContext{}.Extract(base, propagation.MapCarrier(m.TraceContext))
	return tracer.Start(parent, "handler")
}

// WithTrace records a handler span around each invocation.
func WithTrace(tracer trace.Tracer, invoke Invoke) Invoke {
	return func(ctx context.Context, m DispatchTaskMsg) ResultMsg {
		child, span := handlerContext(ctx, tracer, m)
		defer span.End()
		return invoke(child, m)
	}
}
