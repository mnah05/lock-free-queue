package internal

import (
	"context"
	"sync/atomic"

	"lf/internal/cancellation"
)

type Node[T any] struct {
	value T
	ptr   atomic.Pointer[Node[T]]
}

type Queue[T any] struct {
	head atomic.Pointer[Node[T]]
	tail atomic.Pointer[Node[T]]
}

func New[T any]() *Queue[T] {
	dummy := &Node[T]{}
	q := &Queue[T]{}
	q.head.Store(dummy)
	q.tail.Store(dummy)

	return q
}

// Insert adds val to the back of the queue.
func (q *Queue[T]) Insert(val T) {
	_ = q.insert(nil, val)
}

// InsertContext adds val to the back of the queue, cancelling the request if
// it performs the insertion past the request deadline or ctx is cancelled.
// If the context is already cancelled, val is not inserted and ctx.Err() is
// returned. A nil ctx is treated as context.Background().
func (q *Queue[T]) InsertContext(parent context.Context, val T) error {
	ctx, cancel := cancellation.WithTimeout(parent)
	defer cancel()

	return q.insert(ctx, val)
}

// insert adds val with optional context cancellation. When ctx is nil the
// operation cannot be cancelled.
func (q *Queue[T]) insert(ctx context.Context, val T) error {
	node := &Node[T]{value: val}
	for {
		if err := ctxErr(ctx); err != nil {
			return err
		}

		tail := q.tail.Load()
		next := tail.ptr.Load()

		if tail != q.tail.Load() {
			continue
		}
		if next != nil {
			// Help advance a lagging tail.
			q.tail.CompareAndSwap(tail, next)
			continue
		}
		// Link the new node and move tail to it.
		if tail.ptr.CompareAndSwap(nil, node) {
			// The node is linked, so advancing tail is required even if
			// ctx was cancelled concurrently.
			q.tail.CompareAndSwap(tail, node)
			return nil
		}
	}
}

// Remove takes the element at the front of the queue.
// It returns the zero value and false when the queue is empty.
func (q *Queue[T]) Remove() (T, bool) {
	val, ok, _ := q.remove(nil)
	return val, ok
}

// RemoveContext takes the element at the front of the queue. It returns the
// zero value and false when the queue is empty. If ctx is cancelled before the
// removal completes, it returns the zero value, false, and ctx.Err(). A nil
// ctx is treated as context.Background().
func (q *Queue[T]) RemoveContext(parent context.Context) (T, bool, error) {
	ctx, cancel := cancellation.WithTimeout(parent)
	defer cancel()

	return q.remove(ctx)
}

// remove takes the front element with optional context cancellation. When ctx
// is nil the operation cannot be cancelled.
func (q *Queue[T]) remove(ctx context.Context) (T, bool, error) {
	var zero T
	for {
		if err := ctxErr(ctx); err != nil {
			return zero, false, err
		}

		head := q.head.Load()
		tail := q.tail.Load()
		next := head.ptr.Load()

		if head != q.head.Load() {
			continue
		}
		if head == tail {
			if next == nil {
				return zero, false, nil
			}
			// A node is linked but tail is behind it; help advance tail.
			q.tail.CompareAndSwap(tail, next)
			continue
		}
		// Make the next node the new dummy head.
		if q.head.CompareAndSwap(head, next) {
			return next.value, true, nil
		}
	}
}

func ctxErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}
