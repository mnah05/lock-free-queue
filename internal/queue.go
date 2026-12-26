package internal

import "sync/atomic"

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
	node := &Node[T]{value: val}
	for {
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
			q.tail.CompareAndSwap(tail, node)
			return
		}
	}
}

// Remove takes the element at the front of the queue.
// It returns the zero value and false when the queue is empty.
func (q *Queue[T]) Remove() (T, bool) {
	var zero T
	for {
		head := q.head.Load()
		tail := q.tail.Load()
		next := head.ptr.Load()

		if head != q.head.Load() {
			continue
		}
		if head == tail {
			if next == nil {
				return zero, false
			}
			// A node is linked but tail is behind it; help advance tail.
			q.tail.CompareAndSwap(tail, next)
			continue
		}
		// Make the next node the new dummy head.
		if q.head.CompareAndSwap(head, next) {
			return next.value, true
		}
	}
}
