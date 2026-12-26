package main_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"lf/internal"
	"lf/internal/cancellation"
)

const integrationTimeout = 30 * time.Second

func waitForIntegration(t *testing.T, wg *sync.WaitGroup) {
	t.Helper()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(integrationTimeout):
		t.Fatalf("timed out after %s waiting for request goroutines", integrationTimeout)
	}
}

// TestConcurrentRequestsIntegration exercises the queue through concurrent
// request goroutines that each use the cancellation package to bound their
// insert and remove calls.
func TestConcurrentRequestsIntegration(t *testing.T) {
	const (
		producerGoroutines = 4
		consumerGoroutines = 4
		itemsPerProducer   = 1000
		totalItems         = producerGoroutines * itemsPerProducer
	)

	q := internal.New[int]()
	start := make(chan struct{})
	doneInserting := make(chan struct{})
	errs := make(chan error, producerGoroutines+consumerGoroutines+1)

	results := make([][]int, consumerGoroutines)

	var (
		wg          sync.WaitGroup
		producersWG sync.WaitGroup
	)

	producersWG.Add(producerGoroutines)
	wg.Add(producerGoroutines + consumerGoroutines + 1)

	for p := 0; p < producerGoroutines; p++ {
		p := p
		go func() {
			defer wg.Done()
			defer producersWG.Done()
			<-start

			for i := 0; i < itemsPerProducer; i++ {
				ctx, cancel := cancellation.WithTimeout(context.Background())
				err := q.InsertContext(ctx, p*itemsPerProducer+i)
				cancel()
				if err != nil {
					select {
					case errs <- err:
					default:
					}
					return
				}
			}
		}()
	}

	go func() {
		defer wg.Done()
		<-start
		producersWG.Wait()
		close(doneInserting)
	}()

	for c := 0; c < consumerGoroutines; c++ {
		c := c
		go func() {
			defer wg.Done()
			<-start

			var local []int
			defer func() { results[c] = local }()

			for {
				ctx, cancel := cancellation.WithTimeout(context.Background())
				v, ok, err := q.RemoveContext(ctx)
				cancel()
				if err != nil {
					select {
					case errs <- err:
					default:
					}
					return
				}
				if ok {
					local = append(local, v)
					continue
				}

				select {
				case <-doneInserting:
					for {
						ctx, cancel := cancellation.WithTimeout(context.Background())
						v, ok, err := q.RemoveContext(ctx)
						cancel()
						if err != nil {
							select {
							case errs <- err:
							default:
							}
							return
						}
						if !ok {
							return
						}
						local = append(local, v)
					}
				default:
					time.Sleep(time.Microsecond)
				}
			}
		}()
	}

	close(start)
	waitForIntegration(t, &wg)

	select {
	case err := <-errs:
		t.Fatalf("request goroutine failed: %v", err)
	default:
	}

	seen := make([]bool, totalItems)
	removed := 0
	for _, local := range results {
		removed += len(local)
		for _, v := range local {
			if v < 0 || v >= totalItems {
				t.Fatalf("removed out-of-range value %d", v)
			}
			if seen[v] {
				t.Fatalf("value %d removed more than once", v)
			}
			seen[v] = true
		}
	}
	if removed != totalItems {
		t.Fatalf("removed %d items, want %d", removed, totalItems)
	}
	for v, ok := range seen {
		if !ok {
			t.Fatalf("value %d was never removed", v)
		}
	}

	if got, ok, err := q.RemoveContext(context.Background()); err != nil || ok || got != 0 {
		t.Fatalf("final RemoveContext = (%d, %v, %v), want (0, false, nil)", got, ok, err)
	}
}

// TestCancelledRequestDoesNotCorruptQueue verifies that a request cancelled by
// the caller is rejected while the queue remains available to later requests.
func TestCancelledRequestDoesNotCorruptQueue(t *testing.T) {
	q := internal.New[string]()

	requestCtx, cancelRequest := cancellation.WithTimeout(context.Background())
	cancelRequest()

	if err := q.InsertContext(requestCtx, "cancelled"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled InsertContext error = %v, want %v", err, context.Canceled)
	}

	ctx, cancel := cancellation.WithTimeout(context.Background())
	defer cancel()
	if err := q.InsertContext(ctx, "accepted"); err != nil {
		t.Fatalf("InsertContext after cancelled request error = %v, want nil", err)
	}

	if _, ok, err := q.RemoveContext(requestCtx); !errors.Is(err, context.Canceled) || ok {
		t.Fatalf("cancelled RemoveContext = (ok=%v, err=%v), want (false, %v)", ok, err, context.Canceled)
	}

	got, ok, err := q.RemoveContext(ctx)
	if err != nil || !ok || got != "accepted" {
		t.Fatalf("RemoveContext after cancelled request = (%q, %v, %v), want (\"accepted\", true, nil)", got, ok, err)
	}
}

// TestRequestTimeoutConfiguration verifies requests use the 5-second default
// timeout exposed by the cancellation package.
func TestRequestTimeoutConfiguration(t *testing.T) {
	ctx, cancel := cancellation.WithTimeout(context.Background())
	defer cancel()

	deadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("request context has no deadline")
	}
	remaining := time.Until(deadline)
	if remaining <= 4*time.Second || remaining > 5*time.Second {
		t.Fatalf("request deadline is %s away, want at most 5s", remaining)
	}

	q := internal.New[int]()
	if err := q.InsertContext(ctx, 1); err != nil {
		t.Fatalf("InsertContext error = %v, want nil", err)
	}
	if got, ok, err := q.RemoveContext(ctx); err != nil || !ok || got != 1 {
		t.Fatalf("RemoveContext = (%d, %v, %v), want (1, true, nil)", got, ok, err)
	}
}
