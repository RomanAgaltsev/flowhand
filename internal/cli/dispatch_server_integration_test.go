//go:build integration

package cli

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"
	"uuid"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	pb "github.com/RomanAgaltsev/flowhand/api/proto/gen/flowhand/v1"
	"github.com/RomanAgaltsev/flowhand/internal/testutil/pgtest"
)

func TestServerCommandPairsAndDrains(t *testing.T) {
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })
	httpAddr, rpcAddr := freeAddr(t), freeAddr(t)
	for rpcAddr == httpAddr {
		rpcAddr = freeAddr(t)
	}
	t.Setenv("FLOWHAND_HTTP_ADDR", httpAddr)
	t.Setenv("FLOWHAND_DB_DSN", pgtest.EmptyDSN(t))
	t.Setenv("FLOWHAND_OBS_OTLP_ENDPOINT", "127.0.0.1:1")
	f := serverCmd.Flags().Lookup("dispatch-addr")
	old, changed := f.Value.String(), f.Changed
	t.Cleanup(func() { rootCmd.SetArgs(nil); require.NoError(t, f.Value.Set(old)); f.Changed = changed })

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	lifetime, shutdown := context.WithCancel(ctx)
	exited := make(chan error, 1)
	rootCmd.SetArgs([]string{"server", "--dispatch-addr", rpcAddr})
	go func() { exited <- rootCmd.ExecuteContext(lifetime) }()
	defer func() {
		shutdown()
		select {
		case err := <-exited:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Error("server did not stop:", ctx.Err())
		}
	}()
	httpClient := &http.Client{Timeout: time.Second}
	defer httpClient.CloseIdleConnections()
	require.Eventually(t, func() bool {
		return answers(ctx, t, httpClient, "http://"+httpAddr+"/metrics")
	}, 5*time.Second, 20*time.Millisecond)

	dial := func() pb.DispatchServiceClient {
		conn, err := grpc.NewClient(rpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, conn.Close()) })
		return pb.NewDispatchServiceClient(conn)
	}
	a, b := dial(), dial()
	work, err := a.Stream(ctx)
	require.NoError(t, err)
	reg := &pb.Register{WorkerId: "W", SessionId: uuid.New().String(), Handlers: []string{"echo"}}
	require.NoError(t, work.Send(&pb.StreamRequest{Kind: &pb.StreamRequest_Register{Register: reg}}))
	require.Eventually(t, func() bool {
		ctrl, err := b.Control(ctx, &pb.ControlRequest{WorkerId: reg.WorkerId, SessionId: reg.SessionId})
		if err != nil {
			return false
		}
		ready, err := ctrl.Recv()
		return err == nil && ready.GetReady() != nil
	}, time.Second, time.Millisecond)

	shutdown()
	frame, err := work.Recv()
	require.NoError(t, err)
	require.NotNil(t, frame.GetDrain())
	require.NoError(t, work.CloseSend())
	_, err = work.Recv()
	require.ErrorIs(t, err, io.EOF)
}
