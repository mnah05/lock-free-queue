package internal_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"lf/internal"
)

func TestInsertAndRemoveContext(t *testing.T) {
	q := internal.New[int]()
	ctx := context.Background()

	for i := 0; i < 100; i++ {
		if err := q.InsertContext(ctx, i); err != nil {
			t.Fatalf("InsertContext(%d) error = %v, want nil", i, err)
		}
	}

	for i := 0; i < 100; i++ {
		got, ok, err := q.RemoveContext(ctx)
		if err != nil {
			t.Fatalf("RemoveContext #%d error = %v, want nil", i, err)
		}
		if !ok || got != i {
			t.Fatalf("RemoveContext #%d = (%d, %v), want (%d, true)", i, got, ok, i)
		}
	}

	got, ok, err := q.RemoveContext(ctx)
	if err != nil {
		t.Fatalf("RemoveContext on empty queue error = %v, want nil", err)
	}
	if ok || got != 0 {
		t.Fatalf("RemoveContext on empty queue = (%d, %v), want (0, false)", got, ok)
	}
}

func TestInsertContextAlreadyCancelled(t *testing.T) {
	q := internal.New[int]()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := q.InsertContext(ctx, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("InsertContext error = %v, want %v", err, context.Canceled)
	}

	if got, ok := remove(q); ok || got != 0 {
		t.Fatalf("queue changed after cancelled insert: Remove = (%d, %v), want (0, false)", got, ok)
	}
}

func TestRemoveContextAlreadyCancelled(t *testing.T) {
	q := internal.New[int]()
	if err := q.InsertContext(context.Background(), 1); err != nil {
		t.Fatalf("InsertContext() error = %v, want nil", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	got, ok, err := q.RemoveContext(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RemoveContext error = %v, want %v", err, context.Canceled)
	}
	if ok || got != 0 {
		t.Fatalf("RemoveContext = (%d, %v), want (0, false)", got, ok)
	}

	// The cancelled removal must not have removed the element.
	got, ok, err = q.RemoveContext(context.Background())
	if err != nil || !ok || got != 1 {
		t.Fatalf("RemoveContext after cancelled removal = (%d, %v, %v), want (1, true, nil)", got, ok, err)
	}
}

func TestContextOperationsPropagateDeadlineExceeded(t *testing.T) {
	q := internal.New[int]()
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	if err := q.InsertContext(ctx, 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("InsertContext error = %v, want %v", err, context.DeadlineExceeded)
	}

	got, ok, err := q.RemoveContext(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("RemoveContext error = %v, want %v", err, context.DeadlineExceeded)
	}
	if ok || got != 0 {
		t.Fatalf("RemoveContext = (%d, %v), want (0, false)", got, ok)
	}
}

func TestContextOperationsAcceptNilContext(t *testing.T) {
	q := internal.New[int]()
	ctx := context.TODO()
	if err := q.InsertContext(ctx, 7); err != nil {
		t.Fatalf("InsertContext(nil) error = %v, want nil", err)
	}
	got, ok, err := q.RemoveContext(ctx)
	if err != nil || !ok || got != 7 {
		t.Fatalf("RemoveContext(nil) = (%d, %v, %v), want (7, true, nil)", got, ok, err)
	}
}

func TestConcurrentContextOperations(t *testing.T) {
	const (
		producers   = 8
		consumers   = 8
		perProducer = 500
		total       = producers * perProducer
	)

	q := internal.New[int]()
	start := make(chan struct{})
	errs := make(chan error, producers+consumers)

	var wg sync.WaitGroup
	wg.Add(producers + consumers)

	for p := 0; p < producers; p++ {
		p := p
		go func() {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			for i := 0; i < perProducer; i++ {
				if err := q.InsertContext(ctx, p*perProducer+i); err != nil {
					errs <- err
					return
				}
			}
		}()
	}

	results := make([][]int, consumers)
	for c := 0; c < consumers; c++ {
		c := c
		go func() {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			for {
				v, ok, err := q.RemoveContext(ctx)
				if err != nil {
					errs <- err
					return
				}
				if !ok {
					return
				}
				results[c] = append(results[c], v)
			}
		}()
	}

	close(start)
	waitWithTimeout(t, &wg, testTimeout)
	close(errs)

	for err := range errs {
		t.Fatalf("concurrent context operation error = %v", err)
	}

	// Consumers may stop on an empty observation while other goroutines are
	// still finishing, so drain anything left over.
	for {
		v, ok, err := q.RemoveContext(context.Background())
		if err != nil {
			t.Fatalf("drain RemoveContext error = %v", err)
		}
		if !ok {
			break
		}
		results[0] = append(results[0], v)
	}

	seen := make([]bool, total)
	removed := 0
	for _, local := range results {
		removed += len(local)
		for _, v := range local {
			if v < 0 || v >= total {
				t.Fatalf("removed out-of-range value %d", v)
			}
			if seen[v] {
				t.Fatalf("value %d removed more than once", v)
			}
			seen[v] = true
		}
	}
	if removed != total {
		t.Fatalf("removed %d values, want %d", removed, total)
	}
	for v, ok := range seen {
		if !ok {
			t.Fatalf("value %d was never removed", v)
		}
	}
}
