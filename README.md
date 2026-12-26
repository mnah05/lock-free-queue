# lock-free-queue

A generic, lock-free FIFO queue in Go based on the Michael–Scott queue algorithm.

## Features

- Generic `Queue[T]` supports any element type.
- Multiple goroutines can call `InsertContext` and `RemoveContext` concurrently.
- Context-aware `InsertContext` and `RemoveContext` support cancellation and a 5-second default request timeout through `internal/cancellation`.
- No mutexes; progress is made using atomic compare-and-swap operations.
- Nodes are reclaimed safely by Go's garbage collector.
- Includes sequential, model-based, concurrent stress, context cancellation, and integration tests.

## How it works

The queue is a singly linked list with a permanent **dummy node** at the front.

- `head` points to the dummy node. The first real element is `head.ptr`.
- `tail` points to the last node in the list.
- When the queue is empty, `head` and `tail` point to the same dummy node.
- Each `Node` stores its value and an atomic pointer to the next node.

### InsertContext

1. Read the current `tail` and its successor.
2. If another goroutine changed `tail`, retry.
3. If `tail` already has a successor, help advance `tail` and retry.
4. Otherwise, atomically link the new node with `tail.ptr.CompareAndSwap(nil, node)`.
5. Advance `tail` to the new node. If another goroutine already advanced it, that is fine.

### RemoveContext

1. Read `head`, `tail`, and the first real node (`head.ptr`).
2. If another goroutine changed `head`, retry.
3. If `head == tail`, the queue appears empty:
   - If `head.ptr == nil`, it is genuinely empty; return `(zero, false)`.
   - Otherwise a concurrent `InsertContext` linked a node but has not moved `tail` yet; help advance `tail` and retry.
4. Atomically advance `head` to the next node with `CompareAndSwap`.
5. Return the new head's value, which was the first element in the queue.

## Usage

```go
package main

import (
	"context"
	"fmt"

	"lf/internal"
	"lf/internal/cancellation"
)

func main() {
	q := internal.New[string]()

	// Each request gets a context bounded by the default 5-second timeout.
	ctx, cancel := cancellation.WithTimeout(context.Background())
	defer cancel()

	for _, value := range []string{"first", "second", "third"} {
		if err := q.InsertContext(ctx, value); err != nil {
			fmt.Println("insert cancelled:", err)
			return
		}
	}

	for {
		value, ok, err := q.RemoveContext(ctx)
		if err != nil {
			fmt.Println("remove cancelled:", err)
			return
		}
		if !ok {
			break
		}
		fmt.Println(value)
	}
}
```

Output:

```text
first
second
third
```

## Concurrent throughput demo

Run the included demonstration:

```sh
go run .
```

It starts 10,000 goroutines (5,000 producers and 5,000 consumers) against both the lock-free queue and a mutex-protected queue with the same context semantics, reports elapsed time, throughput, and verifies that every item is removed exactly once. It also demonstrates that a cancelled request is rejected without modifying the queue.

## Testing

```sh
go test ./...
go test -race ./...
```

The test suite covers:

- Empty-queue behavior and repeated empty removals.
- Sequential FIFO ordering and reuse after draining.
- Randomized interleaved operations checked against a slice model.
- Single-producer/single-consumer concurrent FIFO ordering.
- Multiple producers with one consumer, preserving per-producer order.
- One producer with multiple consumers, verifying each value is removed exactly once.
- Multiple producers and multiple consumers over repeated stress rounds.
- Context-aware insert/remove success, cancellation, deadline propagation, and nil-context behavior.
- Cancellation package timeout configuration and parent cancellation propagation.
- Integration tests with concurrent request goroutines using the cancellation package.
- Deadlock/livelock detection through operation timeouts.
- Go race detector checks.

## Cancellation

`InsertContext` and `RemoveContext` accept a `context.Context` and return an error when the request is cancelled. The `internal/cancellation` package wraps the caller's context with `DefaultTimeout` (5 seconds):

```go
ctx, cancel := cancellation.WithTimeout(requestCtx)
defer cancel()

if err := q.InsertContext(ctx, value); err != nil {
	// err is context.Canceled or context.DeadlineExceeded
}
```

- If the caller's context is cancelled or has an earlier deadline, that cancellation wins.
- Operations check the context before each CAS attempt; a request that exceeds the timeout is cancelled.
- A cancelled insert does not add an element. A cancelled remove does not remove an element.
- Once an atomic CAS has committed an element, the operation finishes consistently even if cancellation races with it.
- A nil context is treated as `context.Background()`.
- `InsertContext` and `RemoveContext` are the only queue mutation APIs.

## Guarantees and notes

- **Lock-free, not wait-free:** the queue always makes progress, but an individual operation may retry under contention.
- **Use `internal.New[T]()`:** the zero value of `Queue` is not ready for use.
- **Do not copy a `Queue` after first use:** it contains atomic pointers.
- **FIFO ordering:** elements are removed in the order they were inserted.
- **Complexity:** `InsertContext` and `RemoveContext` take amortized O(1) time.
- **Requests are bounded:** context-aware operations are cancelled after 5 seconds by default; use a parent context to cancel earlier or propagate request cancellation.

## References

- Maged M. Michael and Michael L. Scott, *Simple, Fast, and Practical Non-Blocking and Blocking Concurrent Queue Algorithms* (PODC 1996).
