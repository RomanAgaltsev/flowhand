package dispatch

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/RomanAgaltsev/flowhand/internal/worker"
)

type installed struct {
	nonce string
	key   Key
}

func TestBackpressureAndControl(t *testing.T) {
	r := recorder()
	ready := make(chan installed, 6)
	s := NewServer(r, r, func(ctx context.Context, _, nonce string, k Key) error {
		return sendLocal(ctx, ready, installed{nonce, k})
	})
	ctx, a, b := peers(t, s)
	release := make(chan struct{})
	var entered, started atomic.Int32
	first := make(chan Key, 1)
	d, err := worker.NewDispatcher(1)
	require.NoError(t, err)
	err = d.Register(worker.HandlerSpec{Name: "echo", DefaultTimeout: time.Minute, Fn: func(c context.Context, h worker.HandlerContext) (worker.Result, error) {
		if entered.Add(1) == 1 {
			first <- Key{TaskID: h.TaskID()}
		}
		select {
		case <-release:
			return worker.Result{Body: h.Payload()}, nil
		case <-c.Done():
			return worker.Result{}, c.Err()
		}
	}})
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() {
		done <- RunWorker(ctx, a, b, "W", []string{"echo"}, 3, 2, func(c context.Context, m DispatchTaskMsg) ResultMsg {
			started.Add(1)
			res, err := d.Run(c, worker.Task{ID: m.TaskID, Handler: m.Handler, Attempt: int(m.Attempt), Payload: m.Payload})
			if errors.Is(err, context.Canceled) {
				return ResultMsg{ErrorClass: "canceled"}
			}
			return ResultMsg{Success: err == nil, Body: res.Body}
		})
	}()
	tasks := make(map[Key]bool)
	byID := make(map[string]Key)
	for range 6 {
		m := nextTask()
		tasks[m.Key] = true
		byID[m.TaskID.String()] = m.Key
		require.Eventually(t, func() bool { return s.Dispatch("W", m) == nil }, time.Second, time.Millisecond)
	}
	seen := make(map[Key]bool)
	var nonce string
	for range 6 {
		ack := receive(t, ctx, ready)
		nonce = ack.nonce
		seen[ack.key] = true
	}
	require.Equal(t, tasks, seen)
	running := byID[receive(t, ctx, first).TaskID.String()]
	require.Eventually(t, func() bool { return started.Load() >= 3 }, time.Second, time.Millisecond)
	require.EqualValues(t, 3, started.Load())
	require.EqualValues(t, 1, entered.Load())
	require.Equal(t, codes.Unavailable, status.Code(s.SendCancel("W", "old", running)))
	require.NoError(t, s.SendCancel("W", nonce, running))
	select {
	case canceled := <-r.results:
		require.Equal(t, running, canceled.msg.Key)
		require.Equal(t, "canceled", canceled.msg.ErrorClass)
	case <-ctx.Done():
		t.Fatal("no cancellation result while the work queue was full")
	}
	delete(tasks, running)
	require.NoError(t, s.Drain("W"))
	close(release)
	require.NoError(t, receive(t, ctx, done))
	for range 5 {
		got := receive(t, ctx, r.results)
		require.True(t, tasks[got.msg.Key])
		require.True(t, got.msg.Success)
		delete(tasks, got.msg.Key)
	}
	require.Empty(t, tasks)
	require.EqualValues(t, 6, started.Load())
	require.EqualValues(t, 6, entered.Load())
}
