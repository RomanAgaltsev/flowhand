package handlers

import (
	"errors"
	"sync"
	"testing"

	"github.com/RomanAgaltsev/flowhand/internal/worker"
)

// TestSlowLeakLifecycle checks acquisition, input validation and fixture-owned cleanup.
func TestSlowLeakLifecycle(t *testing.T) {
	stop, started, exited := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var wg sync.WaitGroup
	var retained []byte
	cleanup := sync.OnceFunc(func() {
		close(stop)
		wg.Wait()
		retained = nil
	})
	t.Cleanup(cleanup)
	calls := 0
	catalog := Catalog{Hold: func(goroutines, bytes int) error {
		calls++
		if goroutines != 1 || bytes != 64 || retained != nil {
			return errors.New("outside fixture budget")
		}
		retained = make([]byte, bytes)
		wg.Go(func() {
			close(started)
			<-stop
			close(exited)
		})
		<-started
		return nil
	}}
	d := registeredHandler(t, "slow.leak", catalog.SlowLeak)
	for _, invalid := range []string{`{"leak_goroutines":-1}`, `{"leak_bytes":-1}`} {
		_, err := d.Run(t.Context(), worker.Task{Handler: "slow.leak", Payload: []byte(invalid)})
		if err == nil || calls != 0 {
			t.Fatalf("invalid payload %s: err=%v, Hold calls=%d", invalid, err, calls)
		}
	}
	payload := []byte(`{"leak_goroutines":1,"leak_bytes":64}`)
	if _, err := d.Run(t.Context(), worker.Task{Handler: "slow.leak", Payload: payload}); err != nil || calls != 1 || len(retained) != 64 {
		t.Fatalf("acquisition: err=%v, Hold calls=%d, retained bytes=%d", err, calls, len(retained))
	}
	select {
	case <-exited:
		t.Fatal("fixture goroutine exited before cleanup")
	default:
	}
	cleanup()
	select {
	case <-exited:
		if retained != nil {
			t.Fatal("cleanup retained the byte slice")
		}
	default:
		t.Fatal("cleanup returned before the goroutine exited")
	}
}
