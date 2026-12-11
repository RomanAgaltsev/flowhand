package dispatch

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/RomanAgaltsev/flowhand/api/proto/gen/flowhand/v1"
)

func TestRetireOldSession(t *testing.T) {
	var r registry
	a := r.register(&pb.Register{WorkerId: "W", SessionId: "A"})
	b := r.register(&pb.Register{WorkerId: "W", SessionId: "B"})
	r.drop(a)
	require.Same(t, b, r.live["W"], "A's cleanup removed B")
	select {
	case <-a.done:
	default:
		t.Fatal("A never stopped")
	}
	select {
	case <-b.done:
		t.Fatal("A's cleanup stopped B")
	default:
	}
	r.drop(b)
	require.Empty(t, r.live)
	select {
	case <-b.done:
	default:
		t.Fatal("B never stopped")
	}
}

func TestRegistryReplacement(t *testing.T) {
	var r registry
	reg := func(n string) *session {
		return r.register(&pb.Register{WorkerId: "W", SessionId: n, Handlers: []string{"echo"}})
	}
	a := reg("A")
	b := reg("B")
	r.drop(a)
	select {
	case <-a.done:
	default:
		t.Fatal("old session still live")
	}
	task := &pb.StreamResponse{Kind: &pb.StreamResponse_Dispatch{Dispatch: &pb.DispatchTask{Handler: "echo"}}}
	drain := &pb.StreamResponse{Kind: &pb.StreamResponse_Drain{Drain: &pb.Drain{}}}
	require.Equal(t, codes.Unavailable, status.Code(r.enqueue("W", task)))
	_, err := r.attach("W", "A")
	require.Equal(t, codes.Unavailable, status.Code(err))
	paired, err := r.attach("W", "B")
	require.NoError(t, err)
	require.Same(t, b, paired)
	_, err = r.attach("W", "B")
	require.Equal(t, codes.AlreadyExists, status.Code(err))
	require.Equal(t, codes.Unavailable, status.Code(r.enqueue("W", task)), "attachment alone admitted work")
	r.markPaired(b)
	b.work = make(chan *pb.StreamResponse, 1)
	other := &pb.StreamResponse{Kind: &pb.StreamResponse_Dispatch{Dispatch: &pb.DispatchTask{Handler: "missing"}}}
	require.Equal(t, codes.Unavailable, status.Code(r.enqueue("W", other)))
	require.NoError(t, r.enqueue("W", task))
	require.Equal(t, codes.ResourceExhausted, status.Code(r.enqueue("W", drain)))
	require.Same(t, task, <-b.work)
	require.NoError(t, r.enqueue("W", drain))
	require.Equal(t, codes.Unavailable, status.Code(r.enqueue("W", task)))
	r.drop(b)
	require.Empty(t, r.live)
}
