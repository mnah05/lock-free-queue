package main

import (
	"context"
	"fmt"
	"os"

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
			fmt.Fprintln(os.Stderr, "insert:", err)
			return
		}
	}

	for {
		value, ok, err := q.RemoveContext(ctx)
		if err != nil {
			fmt.Fprintln(os.Stderr, "remove:", err)
			return
		}
		if !ok {
			break
		}
		fmt.Println(value)
	}

	fmt.Println("queue is empty")
}
