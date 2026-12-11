package dispatch

import pb "github.com/RomanAgaltsev/flowhand/api/proto/gen/flowhand/v1"

// DrainConnected requests an ordered drain on every paired session with queue space.
// Subsequent calls retry full queues while previously admitted work finishes.
func (s *Server) DrainConnected() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, w := range s.live {
		if !w.paired || w.draining {
			continue
		}
		frame := &pb.StreamResponse{Kind: &pb.StreamResponse_Drain{Drain: &pb.Drain{}}}
		if err := w.offerWorkLocked(frame); err != nil {
			continue
		}
	}
}
