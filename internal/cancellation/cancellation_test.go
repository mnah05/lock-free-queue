// Package cancellation provides helpers for bounding queue requests with a
// context timeout so callers can cancel work that runs too long.
package cancellation

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestDefaultTimeoutIsFiveSeconds(t *testing.T) {
	if DefaultTimeout != 5*time.Second {
		t.Fatalf("DefaultTimeout = %s, want %s", DefaultTimeout, 5*time.Second)
	}
}

func TestWithTimeoutBoundsRequest(t *testing.T) {
	ctx, cancel := WithTimeout(context.Background())
	defer cancel()

	deadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("WithTimeout returned a context without a deadline")
	}

	remaining := time.Until(deadline)
	if remaining <= 4*time.Second || remaining > 5*time.Second {
		t.Fatalf("deadline is %s away, want at most %s", remaining, DefaultTimeout)
	}
}

func TestWithTimeoutHonorsEarlierParentDeadline(t *testing.T) {
	parent, parentCancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer parentCancel()

	ctx, cancel := WithTimeout(parent)
	defer cancel()

	parentDeadline, _ := parent.Deadline()
	deadline, ok := ctx.Deadline()
	if !ok {
		t.Fatal("WithTimeout returned a context without a deadline")
	}
	if !deadline.Equal(parentDeadline) {
		t.Fatalf("deadline = %s, want parent deadline %s", deadline, parentDeadline)
	}

	<-ctx.Done()
	if !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("ctx.Err() = %v, want %v", ctx.Err(), context.DeadlineExceeded)
	}
}

func TestWithTimeoutPropagatesParentCancellation(t *testing.T) {
	parent, parentCancel := context.WithCancel(context.Background())
	ctx, cancel := WithTimeout(parent)
	defer cancel()

	parentCancel()

	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("child context was not cancelled when parent was cancelled")
	}

	if !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatalf("ctx.Err() = %v, want %v", ctx.Err(), context.Canceled)
	}
}

func TestWithTimeoutAcceptsNilParent(t *testing.T) {
	ctx, cancel := WithTimeout(nil)
	defer cancel()

	if _, ok := ctx.Deadline(); !ok {
		t.Fatal("WithTimeout(nil) returned a context without a deadline")
	}
	if err := ctx.Err(); err != nil {
		t.Fatalf("ctx.Err() = %v, want nil", err)
	}
}
