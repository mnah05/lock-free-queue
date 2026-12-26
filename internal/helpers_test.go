package internal_test

import (
	"context"
	"fmt"

	"lf/internal"
)

// insert is a context-aware test helper for operations that are not expected
// to fail or be cancelled.
func insert[T any](q *internal.Queue[T], val T) {
	if err := q.InsertContext(context.Background(), val); err != nil {
		panic(fmt.Sprintf("InsertContext: %v", err))
	}
}

// remove is a context-aware test helper for operations that are not expected
// to fail or be cancelled.
func remove[T any](q *internal.Queue[T]) (T, bool) {
	val, ok, err := q.RemoveContext(context.Background())
	if err != nil {
		panic(fmt.Sprintf("RemoveContext: %v", err))
	}
	return val, ok
}
