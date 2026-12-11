package dispatch

import (
	"context"
	"net"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	pb "github.com/RomanAgaltsev/flowhand/api/proto/gen/flowhand/v1"
	"github.com/RomanAgaltsev/flowhand/internal/testutil"
)

func TestMain(m *testing.M) {
	testutil.VerifyMain(m)
}

type delivery[T any] struct {
	worker string
	msg    T
}
type record struct {
	results chan delivery[ResultMsg]
	beats   chan delivery[HeartbeatMsg]
}

func recorder() *record {
	return &record{
		make(chan delivery[ResultMsg], 16),
		make(chan delivery[HeartbeatMsg], 16),
	}
}

func (r *record) OnResult(ctx context.Context, w string, m ResultMsg) error {
	select {
	case r.results <- delivery[ResultMsg]{w, m}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *record) OnHeartbeat(ctx context.Context, w string, m HeartbeatMsg) error {
	select {
	case r.beats <- delivery[HeartbeatMsg]{w, m}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func receive[T any](t *testing.T, ctx context.Context, q <-chan T) T {
	t.Helper()
	select {
	case v := <-q:
		return v
	case <-ctx.Done():
		t.Fatal("waiting for delivery:", ctx.Err())
		var zero T
		return zero
	}
}

func peers(t *testing.T, s *Server) (context.Context, pb.DispatchServiceClient, pb.DispatchServiceClient) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	lis := bufconn.Listen(1 << 20)
	g := grpc.NewServer()
	pb.RegisterDispatchServiceServer(g, s)
	served := make(chan error, 1)
	go func() { served <- g.Serve(lis) }()
	t.Cleanup(func() { g.Stop(); require.NoError(t, <-served) })
	dial := func() pb.DispatchServiceClient {
		conn, err := grpc.NewClient("passthrough:///worker", grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
		return pb.NewDispatchServiceClient(conn)
	}
	a, b := dial(), dial()
	t.Cleanup(cancel)
	return ctx, a, b
}

func openPair(t *testing.T, ctx context.Context, a, b pb.DispatchServiceClient) pb.DispatchService_StreamClient {
	t.Helper()
	work, err := a.Stream(ctx)
	require.NoError(t, err)
	reg := &pb.Register{WorkerId: "W", SessionId: uuid.New().String(), Handlers: []string{"echo"}}
	require.NoError(t, work.Send(&pb.StreamRequest{Kind: &pb.StreamRequest_Register{Register: reg}}))
	var ctrl pb.DispatchService_ControlClient
	require.Eventually(t, func() bool {
		ctrl, err = b.Control(ctx, &pb.ControlRequest{WorkerId: "W", SessionId: reg.SessionId})
		if err != nil {
			return false
		}
		ready, e := ctrl.Recv()
		return e == nil && ready.GetReady() != nil
	}, time.Second, time.Millisecond)
	return work
}

func nextTask() DispatchTaskMsg {
	key := Key{TaskID: uuid.New(), AttemptID: uuid.New(), LeaseEpoch: 7}
	return DispatchTaskMsg{Key: key, Handler: "echo", Payload: []byte(`{"n":2}`), Attempt: 2}
}

func TestWireRouting(t *testing.T) {
	r := recorder()
	s := NewServer(r, r, IgnoreReady)
	ctx, a, b := peers(t, s)
	old := openPair(t, ctx, a, b)
	work := openPair(t, ctx, a, b)
	_, err := old.Recv()
	require.Equal(t, codes.Unavailable, status.Code(err))
	task := nextTask()
	require.Eventually(t, func() bool { return s.Dispatch("W", task) == nil }, time.Second, time.Millisecond)
	frame, err := work.Recv()
	require.NoError(t, err)
	m := frame.GetDispatch()
	require.NotNil(t, m)
	require.Equal(t, task.Handler, m.Handler)
	require.EqualValues(t, task.Payload, m.Payload)
	require.Equal(t, task.Attempt, m.Attempt)
	beat := &pb.Heartbeat{TaskId: m.TaskId, AttemptId: m.AttemptId, LeaseEpoch: m.LeaseEpoch}
	for _, pct := range []*float32{nil, new(float32)} {
		beat.ProgressPct = pct
		require.NoError(t, work.Send(&pb.StreamRequest{Kind: &pb.StreamRequest_Heartbeat{Heartbeat: beat}}))
		got := receive(t, ctx, r.beats)
		require.Equal(t, delivery[HeartbeatMsg]{"W", HeartbeatMsg{task.Key, pct}}, got)
	}
	res := &pb.Result{TaskId: m.TaskId, AttemptId: m.AttemptId, LeaseEpoch: m.LeaseEpoch, ErrorClass: "panic", ErrorMessage: "boom", ErrorStack: "handler frame"}
	require.NoError(t, work.Send(&pb.StreamRequest{Kind: &pb.StreamRequest_Result{Result: res}}))
	select {
	case got := <-r.results:
		want := ResultMsg{Key: task.Key, ErrorClass: "panic", ErrorMessage: "boom", ErrorStack: "handler frame"}
		require.Equal(t, delivery[ResultMsg]{"W", want}, got)
	case got := <-r.beats:
		t.Fatalf("result for attempt %v reached the heartbeat sink", got.msg.AttemptID)
	case <-ctx.Done():
		t.Fatal("neither sink received the result", ctx.Err())
	}
}

func TestProtocolErrors(t *testing.T) {
	for _, kind := range []string{"missing register", "second register", "bad result", "bad heartbeat"} {
		t.Run(kind, func(t *testing.T) {
			r := recorder()
			s := NewServer(r, r, IgnoreReady)
			ctx, a, b := peers(t, s)
			var w pb.DispatchService_StreamClient
			var err error
			if kind == "missing register" {
				w, err = a.Stream(ctx)
				require.NoError(t, err)
			} else {
				w = openPair(t, ctx, a, b)
			}
			frame := &pb.StreamRequest{}
			switch kind {
			case "second register":
				frame.Kind = &pb.StreamRequest_Register{Register: &pb.Register{WorkerId: "X"}}
			case "bad result":
				frame.Kind = &pb.StreamRequest_Result{Result: &pb.Result{TaskId: uuid.New().String(), AttemptId: "?"}}
			case "bad heartbeat":
				frame.Kind = &pb.StreamRequest_Heartbeat{Heartbeat: &pb.Heartbeat{TaskId: "?", AttemptId: uuid.New().String()}}
			}
			require.NoError(t, w.Send(frame))
			_, err = w.Recv()
			require.Equal(t, codes.InvalidArgument, status.Code(err))
			require.Empty(t, r.results)
			require.Empty(t, r.beats)
		})
	}
}

func TestWriteFramesReturnsSendError(t *testing.T) {
	frames := make(chan int, 1)
	frames <- 1
	want := status.Error(codes.Unavailable, "peer disconnected")
	err := writeFrames(t.Context(), nil, frames, func(int) error { return want })
	require.ErrorIs(t, err, want)
}
