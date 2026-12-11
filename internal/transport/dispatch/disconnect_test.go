package dispatch

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/RomanAgaltsev/flowhand/api/proto/gen/flowhand/v1"
)

type cutPeer struct {
	pb.DispatchServiceClient
	child context.Context
}

func (p cutPeer) linked(parent context.Context) context.Context {
	child, cancel := context.WithCancel(parent)
	unlink := context.AfterFunc(p.child, cancel)
	context.AfterFunc(child, func() { unlink() })
	return child
}

func (p cutPeer) Stream(ctx context.Context, opts ...grpc.CallOption) (pb.DispatchService_StreamClient, error) {
	return p.DispatchServiceClient.Stream(p.linked(ctx), opts...)
}

func (p cutPeer) Control(ctx context.Context, req *pb.ControlRequest, opts ...grpc.CallOption) (pb.DispatchService_ControlClient, error) {
	return p.DispatchServiceClient.Control(p.linked(ctx), req, opts...)
}

func TestDisconnectCancelsWork(t *testing.T) {
	for _, side := range []string{"work", "control"} {
		t.Run(side, func(t *testing.T) {
			s := NewServer(Discard{}, Discard{}, IgnoreReady)
			ctx, a, b := peers(t, s)
			child, cut := context.WithCancel(ctx)
			defer cut()
			if side == "work" {
				a = cutPeer{a, child}
			} else {
				b = cutPeer{b, child}
			}
			entered, exited := make(chan struct{}), make(chan struct{})
			done := make(chan error, 1)
			go func() {
				done <- RunWorker(ctx, a, b, "W", []string{"echo"}, 1, 0, func(c context.Context, _ DispatchTaskMsg) ResultMsg {
					close(entered)
					<-c.Done()
					close(exited)
					return ResultMsg{ErrorClass: "canceled"}
				})
			}()
			task := nextTask()
			require.Eventually(t, func() bool { return s.Dispatch("W", task) == nil }, time.Second, time.Millisecond)
			receive(t, ctx, entered)
			cut()
			require.Error(t, receive(t, ctx, done))
			receive(t, ctx, exited)
			require.Eventually(t, func() bool {
				s.mu.Lock()
				defer s.mu.Unlock()
				return s.live["W"] == nil
			}, time.Second, time.Millisecond)
			require.Equal(t, codes.Unavailable, status.Code(s.Dispatch("W", task)))
		})
	}
}
