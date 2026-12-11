package dispatch

import (
	"context"
	"errors"
	"io"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/RomanAgaltsev/flowhand/api/proto/gen/flowhand/v1"
)

func writeFrames[T any](ctx context.Context, done <-chan struct{}, q <-chan T, send func(T) error) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done:
			return status.Error(codes.Unavailable, "session retired")
		case frame := <-q:
			if err := send(frame); err != nil {
				return err
			}
		}
	}
}

func waitRPC(ctx context.Context, w *session, errs <-chan error) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-w.done:
		return status.Error(codes.Unavailable, "session retired")
	case err := <-errs:
		return err
	}
}

// Stream registers a worker and exchanges work frames until the session ends.
func (s *Server) Stream(stream pb.DispatchService_StreamServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}

	reg := first.GetRegister()
	if reg.GetWorkerId() == "" || reg.GetSessionId() == "" {
		return status.Error(codes.InvalidArgument, "register first")
	}

	w := s.register(reg)
	defer s.drop(w)

	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()

	errs := make(chan error, 2)

	go func() {
		errs <- writeFrames(ctx, w.done, w.work, stream.Send)
	}()

	go func() {
		for {
			frame, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				errs <- nil
				return
			}
			if err == nil {
				err = s.route(ctx, w, frame)
			}
			if err != nil {
				errs <- err
				return
			}
		}
	}()
	return waitRPC(ctx, w, errs)
}

// Control attaches the independent cancellation stream to its work registration.
func (s *Server) Control(req *pb.ControlRequest, stream pb.DispatchService_ControlServer) error {
	w, err := s.attach(req.WorkerId, req.SessionId)
	if err != nil {
		return err
	}
	defer s.drop(w)
	errs := make(chan error, 1)
	go func() {
		ready := &pb.ControlResponse{
			Kind: &pb.ControlResponse_Ready{
				Ready: &pb.ControlReady{},
			},
		}
		if err := stream.Send(ready); err != nil {
			errs <- err
			return
		}
		s.markPaired(w)
		errs <- writeFrames(stream.Context(), w.done, w.control, stream.Send)
	}()
	return waitRPC(stream.Context(), w, errs)
}
