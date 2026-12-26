// Package cancellation provides helpers for bounding queue requests with a
// context timeout so callers can cancel work that runs too long.
package cancellation

import (
	"context"
	"time"
)

// DefaultTimeout is the maximum time a queue request may take before it is
// cancelled.
const DefaultTimeout = 5 * time.Second

// WithTimeout derives a child context from parent that is cancelled after
// DefaultTimeout or when parent is cancelled, whichever happens first. If
// parent already has an earlier deadline, that deadline is kept.
//
// The returned cancel function must be called when the request finishes to
// release the associated timer resources.
func WithTimeout(parent context.Context) (context.Context, context.CancelFunc) {
	if parent == nil {
		parent = context.Background()
	}
	return context.WithTimeout(parent, DefaultTimeout)
}
