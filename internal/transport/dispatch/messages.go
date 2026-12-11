package dispatch

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/RomanAgaltsev/flowhand/api/proto/gen/flowhand/v1"
	"github.com/RomanAgaltsev/flowhand/internal/domain/tasks"
)

// Key identifies a task attempt under its dispatch-time lease.
type Key struct {
	TaskID     uuid.UUID
	AttemptID  uuid.UUID
	LeaseEpoch tasks.LeaseEpoch
}

// DispatchTaskMsg carries the handler input and trace parent for a committed claim.
type DispatchTaskMsg struct { //nolint:revive // The scheduler's Dispatch port uses this message name.
	Key
	Handler      string
	Payload      json.RawMessage
	Attempt      uint32
	TraceContext map[string]string
}

// ResultMsg carries the successful output or classified failure of one attempt.
type ResultMsg struct {
	Key
	Success      bool
	Body         json.RawMessage
	ErrorClass   string
	ErrorMessage string
	ErrorStack   string
}

// HeartbeatMsg identifies a live attempt. A nil ProgressPct means progress was omitted.
type HeartbeatMsg struct {
	Key
	ProgressPct *float32
}

// ResultSink consumes completed attempts under the worker's registered identity.
type ResultSink interface {
	OnResult(context.Context, string, ResultMsg) error
}

// HeartbeatSink consumes liveness observations under the registered worker identity.
type HeartbeatSink interface {
	OnHeartbeat(context.Context, string, HeartbeatMsg) error
}

// ReadyFunc observes a cancelable attempt on a particular worker session.
type ReadyFunc func(context.Context, string, string, Key) error

type identified interface {
	GetTaskId() string
	GetAttemptId() string
	GetLeaseEpoch() uint64
}

func readKey(m identified) (Key, error) {
	task, err := uuid.Parse(m.GetTaskId())
	if err != nil {
		return Key{}, status.Error(codes.InvalidArgument, "bad task UUID")
	}

	attempt, err := uuid.Parse(m.GetAttemptId())
	if err != nil {
		return Key{}, status.Error(codes.InvalidArgument, "bad attempt UUID")
	}

	return Key{task, attempt, tasks.LeaseEpoch(m.GetLeaseEpoch())}, nil
}

// Discard acknowledges deliveries until the application installs its consumers.
type Discard struct{}

// OnResult acknowledges a result without persisting it.
func (Discard) OnResult(context.Context, string, ResultMsg) error { return nil }

// OnHeartbeat acknowledges a heartbeat without extending the lease.
func (Discard) OnHeartbeat(context.Context, string, HeartbeatMsg) error { return nil }

// IgnoreReady acknowledges readiness when there are no pending cancellations to replay.
func IgnoreReady(context.Context, string, string, Key) error { return nil }

// Server routes work and control frames for registered worker sessions.
type Server struct {
	pb.UnimplementedDispatchServiceServer
	registry
	results ResultSink
	beats   HeartbeatSink
	ready   ReadyFunc
}

// NewServer binds the result, heartbeat and readiness consumers to one session registry.
func NewServer(results ResultSink, beats HeartbeatSink, ready ReadyFunc) *Server {
	return &Server{
		results: results,
		beats:   beats,
		ready:   ready,
	}
}

// Dispatch copies an attempt into the named worker's bounded queue.
// A nil error acknowledges local admission. Execution is confirmed by a result.
func (s *Server) Dispatch(id string, t DispatchTaskMsg) error {
	m := &pb.DispatchTask{
		TaskId:       t.TaskID.String(),
		AttemptId:    t.AttemptID.String(),
		LeaseEpoch:   uint64(t.LeaseEpoch),
		Handler:      t.Handler,
		Attempt:      t.Attempt,
		Payload:      bytes.Clone(t.Payload),
		TraceContext: maps.Clone(t.TraceContext),
	}

	return s.enqueue(id, &pb.StreamResponse{Kind: &pb.StreamResponse_Dispatch{Dispatch: m}})
}

// Drain queues an ordered drain and ends work admission for that session.
func (s *Server) Drain(id string) error {
	return s.enqueue(id, &pb.StreamResponse{Kind: &pb.StreamResponse_Drain{Drain: &pb.Drain{}}})
}

// SendCancel admits a cancellation to the control queue for the matching session.
func (s *Server) SendCancel(id, nonce string, k Key) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	current := s.live[id]
	if current == nil || !current.paired || current.nonce != nonce {
		return status.Error(codes.Unavailable, "control unavailable")
	}

	m := &pb.CancelTask{
		TaskId:     k.TaskID.String(),
		AttemptId:  k.AttemptID.String(),
		LeaseEpoch: uint64(k.LeaseEpoch),
	}

	return offer(current.control, &pb.ControlResponse{Kind: &pb.ControlResponse_Cancel{Cancel: m}})
}

func (s *Server) route(ctx context.Context, w *session, m *pb.StreamRequest) error {
	switch v := m.Kind.(type) {
	case *pb.StreamRequest_Result:
		k, err := readKey(v.Result)
		if err != nil {
			return err
		}
		r := v.Result
		return s.results.OnResult(ctx, w.id, ResultMsg{k, r.Success, r.Body, r.ErrorClass, r.ErrorMessage, r.ErrorStack})
	case *pb.StreamRequest_Heartbeat:
		return s.heartbeat(ctx, w.id, v.Heartbeat)
	case *pb.StreamRequest_AttemptReady:
		k, err := readKey(v.AttemptReady)
		if err != nil {
			return err
		}
		return s.ready(ctx, w.id, w.nonce, k)
	default:
		return status.Error(codes.InvalidArgument, "expected result, heartbeat or readiness")
	}
}

// heartbeat delivers a valid attempt and its optional progress under the session’s worker identity.
func (s *Server) heartbeat(ctx context.Context, id string, m *pb.Heartbeat) error {
	key, err := readKey(m)
	if err != nil {
		return err
	}

	return s.beats.OnHeartbeat(ctx, id, HeartbeatMsg{
		Key:         key,
		ProgressPct: m.ProgressPct,
	})
}
