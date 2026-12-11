package dispatch

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/RomanAgaltsev/flowhand/api/proto/gen/flowhand/v1"
)

func TestAdmissionHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a := &activeCalls{calls: make(map[Key]context.CancelFunc)}
		task := nextTask()
		m := &pb.DispatchTask{TaskId: task.TaskID.String(), AttemptId: task.AttemptID.String(), LeaseEpoch: 7}
		jobs := make(chan job)
		out := make(chan *pb.StreamRequest, 1)
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		require.Equal(t, codes.InvalidArgument, status.Code(a.admit(ctx, m, jobs, out)))
		m.Attempt = 2
		done := make(chan error, 1)
		go func() { done <- a.admit(ctx, m, jobs, out) }()
		synctest.Wait()
		ready := (<-out).GetAttemptReady()
		require.NotNil(t, ready)
		key, err := readKey(ready)
		require.NoError(t, err)
		require.Equal(t, task.Key, key)
		require.Equal(t, codes.AlreadyExists, status.Code(a.admit(ctx, m, jobs, out)))
		a.cancel(key)
		synctest.Wait()
		require.Empty(t, done, "canceling an invocation must preserve its result path")
		j := <-jobs
		require.ErrorIs(t, j.ctx.Err(), context.Canceled)
		require.NoError(t, <-done)
		a.finish(key)
		require.Empty(t, a.calls)
		go func() { done <- a.admit(ctx, m, jobs, out) }()
		synctest.Wait()
		stop()
		require.ErrorIs(t, <-done, context.Canceled)
		require.Empty(t, a.calls, "session loss must release a key awaiting admission")
	})
}
