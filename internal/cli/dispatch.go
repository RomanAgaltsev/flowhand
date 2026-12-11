// internal/cli/dispatch.go
package cli

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"time"

	"go.opentelemetry.io/otel"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/RomanAgaltsev/flowhand/api/proto/gen/flowhand/v1"
	"github.com/RomanAgaltsev/flowhand/internal/domain/tasks"
	"github.com/RomanAgaltsev/flowhand/internal/transport/dispatch"
	"github.com/RomanAgaltsev/flowhand/internal/worker"
)

func init() {
	serverCmd.Flags().String("dispatch-addr", "127.0.0.1:9091", "local worker listener")
	workerCmd.Flags().String("dispatch-addr", "127.0.0.1:9091", "local control-plane address")
	workerCmd.Flags().String("worker-id", "local-worker", "worker identity across reconnects")
	workerCmd.Flags().Int("executors", 3, "number of synchronous dispatch callers")
	workerCmd.Flags().Int("queue", 2, "decoded jobs waiting for a caller")
}

func invokeDispatcher(d *worker.Dispatcher) dispatch.Invoke {
	return func(ctx context.Context, m dispatch.DispatchTaskMsg) dispatch.ResultMsg {
		res, err := d.Run(ctx, worker.Task{ID: m.TaskID, Handler: m.Handler, Payload: m.Payload, Attempt: int(m.Attempt)})
		if err == nil {
			return dispatch.ResultMsg{Success: true, Body: res.Body}
		}
		reply := dispatch.ResultMsg{ErrorMessage: err.Error()}
		var panicErr *worker.PanicError
		switch {
		case errors.As(err, &panicErr):
			reply.ErrorClass = "panic"
			reply.ErrorStack = string(panicErr.Stack)
		case errors.Is(err, context.Canceled):
			reply.ErrorClass = "canceled"
		case errors.Is(err, context.DeadlineExceeded):
			reply.ErrorClass = "timeout"
		case errors.Is(err, tasks.ErrUnknownHandler):
			reply.ErrorClass = "unknown_handler"
		default:
			reply.ErrorClass = "handler_error"
		}
		return reply
	}
}

func runCatalogWorker(ctx context.Context, addr, id string, names []string, n, q int, d *worker.Dispatcher) error {
	opts := grpc.WithTransportCredentials(insecure.NewCredentials())
	closePeer := func(conn *grpc.ClientConn) {
		if err := conn.Close(); err != nil {
			slog.WarnContext(ctx, "closing dispatch connection", "err", err)
		}
	}
	work, err := grpc.NewClient(addr, opts)
	if err != nil {
		return err
	}
	defer closePeer(work)
	control, err := grpc.NewClient(addr, opts)
	if err != nil {
		return err
	}
	defer closePeer(control)
	invoke := dispatch.WithTrace(otel.Tracer("flowhand/worker"), invokeDispatcher(d))
	return dispatch.RunWorker(ctx, pb.NewDispatchServiceClient(work), pb.NewDispatchServiceClient(control), id, names, n, q, invoke)
}

func serveDispatch(ctx context.Context, lis net.Listener, service *dispatch.Server, grace time.Duration) error {
	srv := grpc.NewServer()
	pb.RegisterDispatchServiceServer(srv, service)
	served := make(chan error, 1)
	go func() { served <- srv.Serve(lis) }()
	select {
	case err := <-served:
		return err
	case <-ctx.Done():
	}
	stopped := make(chan struct{})
	go func() { srv.GracefulStop(); close(stopped) }()
	timeout := time.NewTimer(grace)
	defer timeout.Stop()
	retry := time.NewTicker(10 * time.Millisecond)
	defer retry.Stop()
	for {
		service.DrainConnected()
		select {
		case <-stopped:
			return <-served
		case <-retry.C:
		case <-timeout.C:
			srv.Stop()
			<-stopped
			return <-served
		}
	}
}

func serveBoth(ctx context.Context, addr string, grace time.Duration, httpRun func(context.Context) error) error {
	var listener net.ListenConfig
	lis, err := listener.Listen(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("listen for workers: %w", err)
	}
	// grpc.Server.Serve owns lis and closes it on return.
	service := dispatch.NewServer(dispatch.Discard{}, dispatch.Discard{}, dispatch.IgnoreReady)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var group errgroup.Group
	group.Go(func() error { defer cancel(); return httpRun(ctx) })
	group.Go(func() error { defer cancel(); return serveDispatch(ctx, lis, service, grace) })
	return group.Wait()
}
