# lock-free-queue

A generic, lock-free FIFO queue in Go based on the Michael–Scott queue algorithm.

## Features

- Generic `Queue[T]` supports any element type.
- Multiple goroutines can call `Insert` and `Remove` concurrently.
- No mutexes; progress is made using atomic compare-and-swap operations.
- Nodes are reclaimed safely by Go's garbage collector.
- Includes sequential, model-based, and concurrent stress tests.

## How it works

The queue is a singly linked list with a permanent **dummy node** at the front.

- `head` points to the dummy node. The first real element is `head.ptr`.
- `tail` points to the last node in the list.
- When the queue is empty, `head` and `tail` point to the same dummy node.
- Each `Node` stores its value and an atomic pointer to the next node.

### Insert

1. Read the current `tail` and its successor.
2. If another goroutine changed `tail`, retry.
3. If `tail` already has a successor, help advance `tail` and retry.
4. Otherwise, atomically link the new node with `tail.ptr.CompareAndSwap(nil, node)`.
5. Advance `tail` to the new node. If another goroutine already advanced it, that is fine.

### Remove

1. Read `head`, `tail`, and the first real node (`head.ptr`).
2. If another goroutine changed `head`, retry.
3. If `head == tail`, the queue appears empty:
   - If `head.ptr == nil`, it is genuinely empty; return `(zero, false)`.
   - Otherwise a concurrent `Insert` linked a node but has not moved `tail` yet; help advance `tail` and retry.
4. Atomically advance `head` to the next node with `CompareAndSwap`.
5. Return the new head's value, which was the first element in the queue.

## Usage

```go
package main

import (
	"fmt"

	"lf/internal"
)

func main() {
	q := internal.New[string]()

	q.Insert("first")
	q.Insert("second")
	q.Insert("third")

	for {
		value, ok := q.Remove()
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
- Deadlock/livelock detection through operation timeouts.
- Go race detector checks.

## Guarantees and notes

- **Lock-free, not wait-free:** the queue always makes progress, but an individual operation may retry under contention.
- **Use `internal.New[T]()`:** the zero value of `Queue` is not ready for use.
- **Do not copy a `Queue` after first use:** it contains atomic pointers.
- **FIFO ordering:** elements are removed in the order they were inserted.
- **Complexity:** `Insert` and `Remove` take amortized O(1) time.

## References

- Maged M. Michael and Michael L. Scott, *Simple, Fast, and Practical Non-Blocking and Blocking Concurrent Queue Algorithms* (PODC 1996).
