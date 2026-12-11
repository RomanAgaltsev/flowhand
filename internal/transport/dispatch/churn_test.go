package dispatch

import (
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/RomanAgaltsev/flowhand/api/proto/gen/flowhand/v1"
)

func TestConcurrentReplacement(t *testing.T) {
	var r registry
	var workers sync.WaitGroup
	frame := &pb.StreamResponse{Kind: &pb.StreamResponse_Dispatch{Dispatch: &pb.DispatchTask{Handler: "echo"}}}
	unexpected := make(chan error, 4)
	for range 4 {
		workers.Go(func() {
			for range 100 {
				s := r.register(&pb.Register{WorkerId: "W", Handlers: []string{"echo"}})
				r.markPaired(s)
				r.drop(s)
			}
		})
		workers.Go(func() {
			for range 500 {
				err := r.enqueue("W", frame)
				switch status.Code(err) {
				case codes.OK, codes.Unavailable, codes.ResourceExhausted:
				default:
					unexpected <- err
					return
				}
			}
		})
	}
	done := make(chan struct{})
	go func() { workers.Wait(); close(done) }()
	select {
	case <-done:
		select {
		case err := <-unexpected:
			t.Fatal(err)
		default:
		}
	case <-time.After(5 * time.Second):
		t.Fatal("registry operations failed to finish")
	}
}
