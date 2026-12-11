package cli

import (
	"context"
	"io"
	"net"
	"testing"
	"time"
	"uuid"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/RomanAgaltsev/flowhand/internal/transport/dispatch"
)

type resultAt struct {
	id  string
	msg dispatch.ResultMsg
}
type observedResults chan resultAt

func (r observedResults) OnResult(ctx context.Context, id string, m dispatch.ResultMsg) error {
	select {
	case r <- resultAt{id, m}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestWorkerCommandRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	serverCtx, shutdown := context.WithCancel(ctx)
	defer shutdown()
	var listener net.ListenConfig
	lis, err := listener.Listen(ctx, "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	results := make(observedResults, 2)
	s := dispatch.NewServer(results, dispatch.Discard{}, dispatch.IgnoreReady)
	serving, working := make(chan error, 1), make(chan error, 1)
	go func() { serving <- serveDispatch(serverCtx, lis, s, time.Second) }()
	// Use the command's actual flag definitions and RunE. Leave the shared command's values intact.
	cmd := &cobra.Command{Use: "worker"}
	cmd.SetContext(ctx)
	cmd.SetOut(io.Discard)
	cmd.Flags().String("config", "", "test configuration")
	cmd.Flags().AddFlagSet(workerCmd.Flags())
	for k, v := range map[string]string{"dispatch-addr": lis.Addr().String(), "worker-id": "W"} {
		f := cmd.Flags().Lookup(k)
		old, changed := f.Value.String(), f.Changed
		require.NoError(t, cmd.Flags().Set(k, v))
		t.Cleanup(func() { require.NoError(t, f.Value.Set(old)); f.Changed = changed })
	}
	go func() { working <- workerCmd.RunE(cmd, nil) }()
	for i, payload := range []string{`{"fail_ratio":0}`, `{"panic_ratio":1}`} {
		key := dispatch.Key{TaskID: uuid.New(), AttemptID: uuid.New(), LeaseEpoch: 7}
		m := dispatch.DispatchTaskMsg{Key: key, Handler: "flaky.tester", Attempt: 2, Payload: []byte(payload)}
		require.Eventually(t, func() bool { return s.Dispatch("W", m) == nil }, 2*time.Second, time.Millisecond)
		select {
		case got := <-results:
			require.Equal(t, "W", got.id)
			require.Equal(t, m.Key, got.msg.Key)
			if i == 0 {
				require.True(t, got.msg.Success)
				require.JSONEq(t, `{"success":true}`, string(got.msg.Body))
			} else {
				require.False(t, got.msg.Success)
				require.Equal(t, "panic", got.msg.ErrorClass)
				require.Contains(t, got.msg.ErrorStack, "handlers.Flaky")
			}
		case err := <-working:
			t.Fatalf("worker exited before its result: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	shutdown()
	for _, done := range []chan error{working, serving} {
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}
