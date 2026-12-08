package cli

import (
	"fmt"

	"github.com/RomanAgaltsev/flowhand/internal/worker"
	"github.com/RomanAgaltsev/flowhand/internal/worker/handlers"
)

// newWorkerDispatcher binds the configured specs to handlers. It includes slow.leak only in dev mode.
func newWorkerDispatcher(defaultCap int, devOnly bool, specs []worker.HandlerSpec, catalog handlers.Catalog) (*worker.Dispatcher, error) {
	d, err := worker.NewDispatcher(defaultCap)
	if err != nil {
		return nil, err
	}
	for _, spec := range specs {
		switch spec.Name {
		case "webhook.deliver":
			spec.Fn = catalog.DeliverWebhook
		case "email.send":
			spec.Fn = catalog.SendEmail
		case "report.build":
			spec.Fn = catalog.BuildReport
		case "flaky.tester":
			spec.Fn = handlers.Flaky
		case "slow.leak":
			if !devOnly {
				continue
			}
			spec.Fn = catalog.SlowLeak
		default:
			return nil, fmt.Errorf("unknown catalog entry %q", spec.Name)
		}
		if err := d.Register(spec); err != nil {
			return nil, fmt.Errorf("register %q: %w", spec.Name, err)
		}
	}
	return d, nil
}
