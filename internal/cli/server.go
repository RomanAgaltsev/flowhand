package cli

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/spf13/cobra"

	"github.com/RomanAgaltsev/flowhand/internal/api"
	"github.com/RomanAgaltsev/flowhand/internal/config"
	"github.com/RomanAgaltsev/flowhand/internal/obs"
	"github.com/RomanAgaltsev/flowhand/internal/repository/outbox"
	repotasks "github.com/RomanAgaltsev/flowhand/internal/repository/tasks"
	"github.com/RomanAgaltsev/flowhand/internal/server"
	"github.com/RomanAgaltsev/flowhand/internal/service/task"
	"github.com/RomanAgaltsev/flowhand/internal/storage"
	"github.com/RomanAgaltsev/flowhand/internal/storage/txmgr"
)

var serverCmd = &cobra.Command{
	Use:   "server",
	Short: "Run the flowhand control plane",
	RunE: func(cmd *cobra.Command, args []string) error {
		cfg, err := config.Load(mustString(cmd, "config"), cmd.Flags())
		if err != nil {
			return fmt.Errorf("load config: %w", err)
		}

		// Already carries the signal handler main installed.
		ctx := cmd.Context()

		shutdown, reg, err := obs.Init(ctx, cfg)
		if err != nil {
			return fmt.Errorf("init obs: %w", err)
		}
		defer func() {
			sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := shutdown(sctx); err != nil {
				slog.Error("obs shutdown failed", "err", err)
			}
		}()

		pool, err := storage.NewPool(ctx, cfg.DB)
		if err != nil {
			return fmt.Errorf("pool: %w", err)
		}
		defer pool.Close()

		// Bottom-up: pool -> tx manager (Resolver+TxRunner) -> repos -> service -> handler.
		txm := txmgr.New(pool)
		tasksRepo := repotasks.New(txm)
		outboxRepo := outbox.New(txm)

		rdb := redis.NewClient(redisOptions(cfg.Redis))
		defer func() {
			if err := rdb.Close(); err != nil {
				slog.Error("redis close failed", "err", err)
			}
		}()
		idempStore := task.NewRedisIdempotencyStore(rdb, slog.Default())

		taskCache, err := task.NewLRUCache(cfg.Cache.Capacity)
		if err != nil {
			return fmt.Errorf("task cache: %w", err)
		}

		h := api.NewHandler(
			task.NewCommander(tasksRepo, outboxRepo, txm, idempStore, acceptAnyHandler{}, slog.Default()),
			task.NewQuerier(tasksRepo, taskCache, cfg.Cache.TTL),
			slog.Default(),
		)

		return serveBoth(ctx, mustString(cmd, "dispatch-addr"), cfg.HTTP.ShutdownTimeout, func(c context.Context) error {
			return server.Run(c, cfg, h, reg)
		})
	},
}

// redisOptions builds the idempotency cache's client. ContextTimeoutEnabled is
// load-bearing: without it go-redis ignores the context's deadline, so the submit
// path's per-call budget does nothing and a Redis that stops answering holds
// every keyed submit for the full read timeout.
func redisOptions(cfg config.Redis) *redis.Options {
	return &redis.Options{
		Addr:                  cfg.Addr,
		DialTimeout:           cfg.DialTimeout,
		ReadTimeout:           cfg.ReadTimeout,
		WriteTimeout:          cfg.WriteTimeout,
		PoolTimeout:           cfg.PoolTimeout,
		ContextTimeoutEnabled: true,
	}
}

// acceptAnyHandler is a placeholder tasks.HandlerCatalog: it accepts every
// non-empty name, and no more validation than that.
//
// It is deliberately permissive rather than empty. An empty catalog would
// reject every submission, and shipping a catalog that silently rejects real
// traffic is worse than shipping one that admits it has no opinion yet. The
// worker runtime owns the real registry; this type goes away with it.
//
// NewHandler already rejects the empty name before consulting a catalog, so
// Has never sees one.
type acceptAnyHandler struct{}

func (acceptAnyHandler) Has(name string) bool { return name != "" }

func mustString(cmd *cobra.Command, name string) string {
	v, err := cmd.Flags().GetString(name)
	if err != nil {
		panic(fmt.Sprintf("flag %q: %v", name, err))
	}
	return v
}
