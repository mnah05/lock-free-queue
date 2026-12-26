package internal_test

import (
	"fmt"
	"math/rand"
	"runtime"
	"sync"
	"testing"
	"time"

	"lf/internal"
)

type item struct {
	producer int
	seq      int
}

const testTimeout = 30 * time.Second

// waitWithTimeout waits for wg and fails the test if the queue appears to be
// stuck (for example because of a lost wakeup or an infinite CAS retry loop).
func waitWithTimeout(t *testing.T, wg *sync.WaitGroup, timeout time.Duration) {
	t.Helper()

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatalf("timed out after %s: possible deadlock or livelock", timeout)
	}
}

func TestEmptyQueue(t *testing.T) {
	q := internal.New[int]()

	for i := 0; i < 1000; i++ {
		got, ok := q.Remove()
		if ok || got != 0 {
			t.Fatalf("Remove on empty queue = (%d, %v), want (0, false)", got, ok)
		}
	}
}

func TestSequentialFIFO(t *testing.T) {
	const n = 20000
	q := internal.New[int]()

	for i := 0; i < n; i++ {
		q.Insert(i)
	}

	for i := 0; i < n; i++ {
		got, ok := q.Remove()
		if !ok || got != i {
			t.Fatalf("Remove #%d = (%d, %v), want (%d, true)", i, got, ok, i)
		}
	}

	if got, ok := q.Remove(); ok || got != 0 {
		t.Fatalf("Remove on drained queue = (%d, %v), want (0, false)", got, ok)
	}

	// The queue must remain usable after being completely drained.
	q.Insert(42)
	if got, ok := q.Remove(); !ok || got != 42 {
		t.Fatalf("Remove after re-insert = (%d, %v), want (42, true)", got, ok)
	}
	if got, ok := q.Remove(); ok || got != 0 {
		t.Fatalf("Remove after re-drain = (%d, %v), want (0, false)", got, ok)
	}
}

func TestInterleavedInsertRemoveAgainstModel(t *testing.T) {
	q := internal.New[int]()
	rng := rand.New(rand.NewSource(42))
	model := make([]int, 0)

	const steps = 20000
	for step := 0; step < steps; step++ {
		if len(model) == 0 || rng.Intn(2) == 0 {
			q.Insert(step)
			model = append(model, step)
			continue
		}

		want := model[0]
		model = model[1:]

		got, ok := q.Remove()
		if !ok || got != want {
			t.Fatalf("step %d: Remove = (%d, %v), want (%d, true)", step, got, ok, want)
		}
	}

	for i, want := range model {
		got, ok := q.Remove()
		if !ok || got != want {
			t.Fatalf("drain %d: Remove = (%d, %v), want (%d, true)", i, got, ok, want)
		}
	}
	if got, ok := q.Remove(); ok || got != 0 {
		t.Fatalf("Remove after drain = (%d, %v), want (0, false)", got, ok)
	}
}

func TestConcurrentSingleProducerSingleConsumerFIFO(t *testing.T) {
	const total = 50000

	q := internal.New[int]()
	start := make(chan struct{})
	errs := make(chan error, 1)

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		<-start
		for i := 0; i < total; i++ {
			q.Insert(i)
		}
	}()

	go func() {
		defer wg.Done()
		<-start

		for expected := 0; expected < total; {
			got, ok := q.Remove()
			if !ok {
				runtime.Gosched()
				continue
			}
			if got != expected {
				select {
				case errs <- fmt.Errorf("Remove = %d, want %d", got, expected):
				default:
				}
				return
			}
			expected++
		}
	}()

	close(start)
	waitWithTimeout(t, &wg, testTimeout)

	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}

	if got, ok := q.Remove(); ok || got != 0 {
		t.Fatalf("final Remove = (%d, %v), want (0, false)", got, ok)
	}
}

func TestConcurrentProducersSingleConsumerPreservesPerProducerOrder(t *testing.T) {
	const (
		producers   = 8
		perProducer = 5000
		total       = producers * perProducer
	)

	q := internal.New[item]()
	start := make(chan struct{})
	errs := make(chan error, 1)

	var wg sync.WaitGroup
	wg.Add(producers + 1)

	for p := 0; p < producers; p++ {
		p := p
		go func() {
			defer wg.Done()
			<-start
			for seq := 0; seq < perProducer; seq++ {
				q.Insert(item{producer: p, seq: seq})
			}
		}()
	}

	go func() {
		defer wg.Done()
		<-start

		next := make([]int, producers)
		for received := 0; received < total; received++ {
			var (
				got item
				ok  bool
			)
			for {
				got, ok = q.Remove()
				if ok {
					break
				}
				runtime.Gosched()
			}

			if got.producer < 0 || got.producer >= producers {
				select {
				case errs <- fmt.Errorf("invalid producer %d", got.producer):
				default:
				}
				return
			}
			if got.seq != next[got.producer] {
				select {
				case errs <- fmt.Errorf("producer %d: got seq %d, want %d", got.producer, got.seq, next[got.producer]):
				default:
				}
				return
			}
			next[got.producer]++
		}
	}()

	close(start)
	waitWithTimeout(t, &wg, testTimeout)

	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}

	if got, ok := q.Remove(); ok || got != (item{}) {
		t.Fatalf("final Remove = (%+v, %v), want (zero, false)", got, ok)
	}
}

func TestConcurrentSingleProducerMultipleConsumers(t *testing.T) {
	const (
		consumers = 8
		total     = 50000
	)

	q := internal.New[int]()
	start := make(chan struct{})
	doneInserting := make(chan struct{})
	errs := make(chan error, consumers)

	consumerResults := make([][]int, consumers)
	var wg sync.WaitGroup
	wg.Add(1 + consumers)

	go func() {
		defer wg.Done()
		defer close(doneInserting)
		<-start
		for i := 0; i < total; i++ {
			q.Insert(i)
		}
	}()

	for c := 0; c < consumers; c++ {
		c := c
		go func() {
			defer wg.Done()
			<-start

			// Each individual consumer's calls to Remove are sequential, so
			// with a single in-order producer its values must be increasing.
			var (
				local []int
				last  = -1
			)
			defer func() { consumerResults[c] = local }()

			check := func(v int) bool {
				if v <= last {
					select {
					case errs <- fmt.Errorf("consumer %d observed %d after %d", c, v, last):
					default:
					}
					return false
				}
				last = v
				local = append(local, v)
				return true
			}

			for {
				v, ok := q.Remove()
				if ok {
					if !check(v) {
						return
					}
					continue
				}

				// The queue looked empty. If all inserts are finished, do one
				// final drain so we cannot miss a value inserted just before
				// doneInserting was closed.
				select {
				case <-doneInserting:
					for {
						v, ok := q.Remove()
						if !ok {
							return
						}
						if !check(v) {
							return
						}
					}
				default:
					runtime.Gosched()
				}
			}
		}()
	}

	close(start)
	waitWithTimeout(t, &wg, testTimeout)

	select {
	case err := <-errs:
		t.Fatal(err)
	default:
	}

	removed := 0
	seen := make([]bool, total)
	for _, local := range consumerResults {
		removed += len(local)
		for _, v := range local {
			if v < 0 || v >= total {
				t.Fatalf("removed out-of-range value %d", v)
			}
			if seen[v] {
				t.Fatalf("removed value %d more than once", v)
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

func TestConcurrentManyProducersAndConsumers(t *testing.T) {
	const (
		rounds      = 3
		producers   = 8
		consumers   = 8
		perProducer = 4000
		total       = producers * perProducer
	)

	for round := 0; round < rounds; round++ {
		q := internal.New[item]()
		start := make(chan struct{})
		doneInserting := make(chan struct{})

		consumerResults := make([][]item, consumers)
		var (
			wg          sync.WaitGroup
			producersWG sync.WaitGroup
		)

		producersWG.Add(producers)
		wg.Add(producers + consumers + 1)

		for p := 0; p < producers; p++ {
			p := p
			go func() {
				defer wg.Done()
				defer producersWG.Done()
				<-start
				for seq := 0; seq < perProducer; seq++ {
					q.Insert(item{producer: p, seq: seq})
				}
			}()
		}

		// Close doneInserting only after every producer goroutine has returned.
		go func() {
			defer wg.Done()
			<-start
			producersWG.Wait()
			close(doneInserting)
		}()

		for c := 0; c < consumers; c++ {
			c := c
			go func() {
				defer wg.Done()
				<-start

				var local []item
				defer func() { consumerResults[c] = local }()

				for {
					v, ok := q.Remove()
					if ok {
						local = append(local, v)
						continue
					}

					select {
					case <-doneInserting:
						for {
							v, ok := q.Remove()
							if !ok {
								return
							}
							local = append(local, v)
						}
					default:
						runtime.Gosched()
					}
				}
			}()
		}

		close(start)
		waitWithTimeout(t, &wg, testTimeout)

		removed := 0
		seen := make([]bool, total)
		for _, local := range consumerResults {
			removed += len(local)
			for _, v := range local {
				if v.producer < 0 || v.producer >= producers ||
					v.seq < 0 || v.seq >= perProducer {
					t.Fatalf("round %d: invalid item %+v", round, v)
				}
				idx := v.producer*perProducer + v.seq
				if seen[idx] {
					t.Fatalf("round %d: item %+v removed more than once", round, v)
				}
				seen[idx] = true
			}
		}

		if removed != total {
			t.Fatalf("round %d: removed %d items, want %d", round, removed, total)
		}
		for idx, ok := range seen {
			if !ok {
				t.Fatalf("round %d: item producer=%d seq=%d was never removed",
					round, idx/perProducer, idx%perProducer)
			}
		}

		if got, ok := q.Remove(); ok || got != (item{}) {
			t.Fatalf("round %d: final Remove = (%+v, %v), want (zero, false)", round, got, ok)
		}
	}
}
