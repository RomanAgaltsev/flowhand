package dispatch

import (
	"slices"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/RomanAgaltsev/flowhand/api/proto/gen/flowhand/v1"
)

type session struct {
	id, nonce                  string
	handlers                   []string
	work                       chan *pb.StreamResponse
	control                    chan *pb.ControlResponse
	done                       chan struct{}
	stop                       func()
	attached, paired, draining bool // guarded by registry.mu
}

type registry struct {
	mu   sync.Mutex
	live map[string]*session
}

func (r *registry) register(m *pb.Register) *session {
	s := &session{
		id:       m.WorkerId,
		nonce:    m.SessionId,
		handlers: slices.Clone(m.Handlers),
		work:     make(chan *pb.StreamResponse, 16),
		control:  make(chan *pb.ControlResponse, 16),
		done:     make(chan struct{}),
	}

	s.stop = sync.OnceFunc(func() {
		close(s.done)
	})

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.live == nil {
		r.live = make(map[string]*session)
	}
	if old := r.live[s.id]; old != nil {
		old.stop()
	}

	r.live[s.id] = s
	return s
}

// drop retires s and preserves any newer registration for the same worker.
func (r *registry) drop(s *session) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.live[s.id] == s {
		delete(r.live, s.id)
	}
	s.stop()
}

func offer[T any](q chan<- T, frame T) error {
	select {
	case q <- frame:
		return nil
	default:
		return status.Error(codes.ResourceExhausted, "queue full")
	}
}

// enqueue admits one work frame to the current paired session, in order with replacement.
func (r *registry) enqueue(id string, frame *pb.StreamResponse) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.live[id]
	if s == nil || !s.paired || s.draining {
		return status.Error(codes.Unavailable, "worker unavailable")
	}
	if task := frame.GetDispatch(); task != nil && !slices.Contains(s.handlers, task.Handler) {
		return status.Error(codes.Unavailable, "handler unavailable")
	}
	return s.offerWorkLocked(frame)
}

// offerWorkLocked admits a frame while the caller holds the registry lock.
func (s *session) offerWorkLocked(frame *pb.StreamResponse) error {
	if err := offer(s.work, frame); err != nil {
		return err
	}
	if frame.GetDrain() != nil {
		s.draining = true
	}
	return nil
}

// attach reserves the current session’s single control stream for its matching nonce.
// A rejected call preserves the existing attachment and work-admission state.
func (r *registry) attach(id, nonce string) (*session, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.live[id]
	if s == nil || s.nonce != nonce {
		return nil, status.Error(codes.Unavailable, "no matching work session")
	}
	if s.attached {
		return nil, status.Error(codes.AlreadyExists, "control already attached")
	}
	s.attached = true
	return s, nil
}

func (r *registry) markPaired(s *session) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.live[s.id] == s {
		s.paired = true
	}
}
