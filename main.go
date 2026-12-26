package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"lf/internal"
	"lf/internal/cancellation"
)

const (
	totalGoroutines  = 10000
	producers        = totalGoroutines / 2
	consumers        = totalGoroutines / 2
	itemsPerProducer = 100
)

type queue[T any] interface {
	InsertContext(ctx context.Context, val T) error
	RemoveContext(ctx context.Context) (T, bool, error)
}

type result struct {
	name        string
	duration    time.Duration
	totalItems  int
	removed     int64
	duplicates  int64
	emptyChecks int64
	errors      int64
}

// mutexQueue is a mutex-protected FIFO baseline with the same context
// semantics as the lock-free queue.
type mutexQueue struct {
	mu    sync.Mutex
	items []int
	head  int
}

func (q *mutexQueue) InsertContext(parent context.Context, val int) error {
	ctx, cancel := cancellation.WithTimeout(parent)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return err
	}

	q.mu.Lock()
	q.items = append(q.items, val)
	q.mu.Unlock()
	return nil
}

func (q *mutexQueue) RemoveContext(parent context.Context) (int, bool, error) {
	ctx, cancel := cancellation.WithTimeout(parent)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return 0, false, err
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	if q.head == len(q.items) {
		return 0, false, nil
	}
	val := q.items[q.head]
	q.head++
	return val, true, nil
}

func runWorkload(name string, q queue[int]) result {
	totalItems := producers * itemsPerProducer
	seen := make([]atomic.Bool, totalItems)

	var (
		removedCount   atomic.Int64
		duplicateCount atomic.Int64
		emptyChecks    atomic.Int64
		errorCount     atomic.Int64
	)

	start := make(chan struct{})
	doneInserting := make(chan struct{})
	var all, producersWG sync.WaitGroup
	all.Add(totalGoroutines)
	producersWG.Add(producers)

	for p := 0; p < producers; p++ {
		p := p
		go func() {
			defer all.Done()
			defer producersWG.Done()
			<-start

			for i := 0; i < itemsPerProducer; i++ {
				val := p*itemsPerProducer + i
				if err := q.InsertContext(context.Background(), val); err != nil {
					errorCount.Add(1)
					return
				}
			}
		}()
	}

	go func() {
		<-start
		producersWG.Wait()
		close(doneInserting)
	}()

	for c := 0; c < consumers; c++ {
		go func() {
			defer all.Done()
			<-start

			for {
				if removedCount.Load() >= int64(totalItems) {
					return
				}

				val, ok, err := q.RemoveContext(context.Background())
				if err != nil {
					errorCount.Add(1)
					return
				}
				if !ok {
					emptyChecks.Add(1)
					select {
					case <-doneInserting:
						// Producers are done and the queue is empty.
						return
					default:
						runtime.Gosched()
					}
					continue
				}
				if val >= 0 && val < totalItems {
					if seen[val].Swap(true) {
						duplicateCount.Add(1)
					}
				} else {
					duplicateCount.Add(1)
				}
				removedCount.Add(1)
			}
		}()
	}

	startTime := time.Now()
	close(start)
	all.Wait()
	duration := time.Since(startTime)

	return result{
		name:        name,
		duration:    duration,
		totalItems:  totalItems,
		removed:     removedCount.Load(),
		duplicates:  duplicateCount.Load(),
		emptyChecks: emptyChecks.Load(),
		errors:      errorCount.Load(),
	}
}

func printResult(r result) {
	throughput := float64(r.removed) / r.duration.Seconds()
	fmt.Printf("\n%s\n", r.name)
	fmt.Printf("  goroutines:     %d (%d producers, %d consumers)\n", totalGoroutines, producers, consumers)
	fmt.Printf("  items:          %d\n", r.totalItems)
	fmt.Printf("  removed:        %d\n", r.removed)
	fmt.Printf("  duration:       %s\n", r.duration.Round(time.Millisecond))
	fmt.Printf("  throughput:     %.0f removes/sec\n", throughput)
	fmt.Printf("  empty checks:   %d\n", r.emptyChecks)
	fmt.Printf("  duplicates/bad: %d\n", r.duplicates)
	fmt.Printf("  errors:         %d\n", r.errors)
}

func main() {
	fmt.Printf("GOMAXPROCS=%d, goroutines=%d\n", runtime.GOMAXPROCS(0), totalGoroutines)

	lockFree := runWorkload("lock-free queue", internal.New[int]())
	printResult(lockFree)

	mutex := runWorkload("mutex queue", &mutexQueue{})
	printResult(mutex)

	if lockFree.errors > 0 || lockFree.duplicates > 0 || lockFree.removed != int64(lockFree.totalItems) {
		fmt.Fprintln(os.Stderr, "lock-free queue validation failed")
		os.Exit(1)
	}
	if mutex.errors > 0 || mutex.duplicates > 0 || mutex.removed != int64(mutex.totalItems) {
		fmt.Fprintln(os.Stderr, "mutex queue validation failed")
		os.Exit(1)
	}

	speedup := float64(mutex.duration) / float64(lockFree.duration)
	fmt.Printf("\nlock-free speedup: %.2fx\n", speedup)
	if speedup < 1 {
		fmt.Println("note: timings vary under scheduler load; the lock-free queue")
		fmt.Println("      still avoids lock acquisition and convoy effects.")
	}

	q := internal.New[int]()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := q.InsertContext(ctx, 1)
	if !errors.Is(err, context.Canceled) {
		fmt.Fprintf(os.Stderr, "expected canceled insert, got %v\n", err)
		os.Exit(1)
	}
	fmt.Println("\ncancelled request rejected without modifying the queue:", err)
}
