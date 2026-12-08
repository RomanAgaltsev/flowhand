package cli

import (
	"fmt"
	"net/http"

	"github.com/spf13/cobra"

	"github.com/RomanAgaltsev/flowhand/internal/config"
	"github.com/RomanAgaltsev/flowhand/internal/worker"
	"github.com/RomanAgaltsev/flowhand/internal/worker/handlers"
)

var workerCmd = &cobra.Command{
	Use:   "worker",
	Short: "Initialize the worker and show its registered handlers",
	RunE: func(cmd *cobra.Command, _ []string) error {
		cfg, err := config.Load(mustString(cmd, "config"), cmd.Flags())
		if err != nil {
			return fmt.Errorf("load worker config: %w", err)
		}
		w := cfg.Worker
		specs := []worker.HandlerSpec{
			{Name: "webhook.deliver", DefaultTimeout: w.DefaultTimeout, ConcurrencyCap: 20, DefaultMaxAttempts: 8},
			{Name: "email.send", DefaultTimeout: w.DefaultTimeout},
			{Name: "report.build", DefaultTimeout: w.DefaultTimeout, ConcurrencyCap: 2},
			{Name: "flaky.tester", DefaultTimeout: w.DefaultTimeout},
			{Name: "slow.leak", DefaultTimeout: w.DefaultTimeout},
		}
		var outbox localOutbox
		catalog := handlers.Catalog{
			HTTPClient: http.DefaultClient,
			SendOnce:   outbox.sendOnce,
			BuildChunk: localReportChunk,
		}
		if w.DevOnly {
			fixture := &leakFixture{stop: make(chan struct{})}
			defer fixture.close()
			catalog.Hold = fixture.hold
		}
		dispatcher, err := newWorkerDispatcher(w.DefaultCap, w.DevOnly, specs, catalog)
		if err != nil {
			return fmt.Errorf("build worker dispatcher: %w", err)
		}
		for _, entry := range specs {
			if spec, ok := dispatcher.Lookup(entry.Name); ok {
				if _, err := fmt.Fprintf(cmd.OutOrStdout(), "%s cap=%d\n", spec.Name, spec.ConcurrencyCap); err != nil {
					return err
				}
			}
		}
		return nil
	},
}
