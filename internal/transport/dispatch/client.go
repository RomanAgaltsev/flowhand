package dispatch

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"
	"uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/RomanAgaltsev/flowhand/api/proto/gen/flowhand/v1"
)

// Invoke executes a decoded attempt under its own cancelable context.
type Invoke func(context.Context, DispatchTaskMsg) ResultMsg

type job struct {
	ctx  context.Context
	task DispatchTaskMsg
}

type activeCalls struct {
	mu    sync.Mutex
	calls map[Key]context.CancelFunc
}

func (a *activeCalls) install(parent context.Context, k Key) (context.Context, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if _, ok := a.calls[k]; ok {
		return nil, status.Error(codes.AlreadyExists, "attempt already installed")
	}
	ctx, cancel := context.WithCancel(parent)
	a.calls[k] = cancel

	return ctx, nil
}

func (a *activeCalls) cancel(k Key) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if cancel := a.calls[k]; cancel != nil {
		cancel()
	}
}

func (a *activeCalls) finish(k Key) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if cancel := a.calls[k]; cancel != nil {
		cancel()

		delete(a.calls, k)
	}
}

func sendLocal[T any](ctx context.Context, q chan<- T, v T) error {
	select {
	case q <- v:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// admit installs the attempt before announcing readiness and hands it to a bounded worker pool.
// A failed handoff releases the installed key. A canceled queued job still produces its result.
func (a *activeCalls) admit(ctx context.Context, m *pb.DispatchTask, jobs chan<- job, out chan<- *pb.StreamRequest) error {
	key, err := readKey(m)
	if err != nil {
		return err
	}
	if m.Attempt == 0 {
		return status.Error(codes.InvalidArgument, "attempt must be positive")
	}

	child, err := a.install(ctx, key)
	if err != nil {
		return err
	}
	ready := &pb.StreamRequest{Kind: &pb.StreamRequest_AttemptReady{
		AttemptReady: &pb.AttemptReady{
			TaskId:     m.TaskId,
			AttemptId:  m.AttemptId,
			LeaseEpoch: m.LeaseEpoch,
		},
	}}
	if err := sendLocal(ctx, out, ready); err != nil {
		a.finish(key)
		return err
	}
	task := DispatchTaskMsg{
		Key:          key,
		Handler:      m.Handler,
		Payload:      m.Payload,
		Attempt:      m.Attempt,
		TraceContext: m.TraceContext,
	}
	if err := sendLocal(ctx, jobs, job{ctx: child, task: task}); err != nil {
		a.finish(key)
		return err
	}
	return nil
}

func controlLoop(ctx context.Context, peer pb.DispatchServiceClient, reg *pb.Register, active *activeCalls) error {
	delay := 5 * time.Millisecond
	for {
		rpc, err := peer.Control(ctx, &pb.ControlRequest{
			WorkerId:  reg.WorkerId,
			SessionId: reg.SessionId,
		})

		var first *pb.ControlResponse
		if err == nil {
			first, err = rpc.Recv()
		}
		if status.Code(err) == codes.Unavailable {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
			delay = min(2*delay, 100*time.Millisecond)
			continue
		}
		if err != nil {
			return err
		}
		if first.GetReady() == nil {
			return status.Error(codes.InvalidArgument, "expected control readiness")
		}
		for {
			frame, err := rpc.Recv()
			if err != nil {
				return err
			}
			cancel := frame.GetCancel()
			if cancel == nil {
				return status.Error(codes.InvalidArgument, "expected cancel")
			}
			k, err := readKey(cancel)
			if err != nil {
				return err
			}
			active.cancel(k)
		}
	}
}

func runJob(ctx context.Context, j job, active *activeCalls, invoke Invoke, out chan<- *pb.StreamRequest) {
	defer active.finish(j.task.Key)
	r := invoke(j.ctx, j.task) //nolint:contextcheck // each job carries its own cancelable child of the session context
	m := &pb.Result{
		TaskId:       j.task.TaskID.String(),
		AttemptId:    j.task.AttemptID.String(),
		LeaseEpoch:   uint64(j.task.LeaseEpoch),
		Success:      r.Success,
		Body:         r.Body,
		ErrorClass:   r.ErrorClass,
		ErrorMessage: r.ErrorMessage,
		ErrorStack:   r.ErrorStack,
	}
	select {
	case out <- &pb.StreamRequest{Kind: &pb.StreamRequest_Result{Result: m}}:
	case <-ctx.Done(): // The connection that could deliver this result is gone.
	}
}

// startExecutors starts n synchronous consumers of jobs. Closing jobs lets all consumers exit.
// Waiting on pool after that close accounts for every admitted invocation and its reply.
func startExecutors(pool *sync.WaitGroup, n int, jobs <-chan job, execute func(job)) {
	for range n {
		pool.Go(func() {
			for job := range jobs {
				execute(job)
			}
		})
	}
}

// RunWorker serves one paired session. Drain flushes admitted work. Transport failure cancels it.
func RunWorker(parent context.Context, workPeer, controlPeer pb.DispatchServiceClient, id string, handlers []string, n, q int, invoke Invoke) error {
	if id == "" || n < 1 || q < 0 || invoke == nil {
		return status.Error(codes.InvalidArgument, "invalid worker configuration")
	}

	ctx, stop := context.WithCancelCause(parent)
	defer stop(nil)

	work, err := workPeer.Stream(ctx)
	if err != nil {
		return err
	}

	reg := &pb.Register{
		WorkerId:  id,
		SessionId: uuid.New().String(),
		Handlers:  handlers,
	}

	first := &pb.StreamRequest{Kind: &pb.StreamRequest_Register{Register: reg}}
	if err := work.Send(first); err != nil {
		return err
	}

	jobs := make(chan job, q)
	out := make(chan *pb.StreamRequest, n)
	active := &activeCalls{
		calls: make(map[Key]context.CancelFunc),
	}

	var closing atomic.Bool
	var peers, pool sync.WaitGroup
	peers.Go(func() {
		err := controlLoop(ctx, controlPeer, reg, active)
		// After our half-close the server can retire control before work reports EOF.
		if !closing.Load() {
			stop(err)
		}
	})

	writerDone := make(chan struct{})
	peers.Go(func() {
		defer close(writerDone)
		for frame := range out {
			if err := work.Send(frame); err != nil {
				stop(err)
				return
			}
		}
		closing.Store(true)
		if err := work.CloseSend(); err != nil {
			stop(err)
		}
	})

	startExecutors(&pool, n, jobs, func(j job) {
		runJob(ctx, j, active, invoke, out)
	})

	for {
		frame, err := work.Recv()
		if err != nil {
			stop(err)
			break
		}
		if frame.GetDrain() != nil {
			break
		}
		task := frame.GetDispatch()
		if task == nil {
			stop(status.Error(codes.InvalidArgument, "expected dispatch"))
			break
		}
		if err := active.admit(ctx, task, jobs, out); err != nil {
			stop(err)
			break
		}
	}
	close(jobs)
	pool.Wait() // Every producer has returned before the outgoing queue closes.
	close(out)
	<-writerDone

	if ctx.Err() == nil {
		// EOF confirms that the server consumed the frames preceding our half-close.
		_, err = work.Recv()
		if !errors.Is(err, io.EOF) {
			if err == nil {
				err = status.Error(codes.InvalidArgument, "frame after drain")
			}
			stop(err)
		}
	}

	cause := context.Cause(ctx)
	stop(nil)
	peers.Wait()

	return cause
}
