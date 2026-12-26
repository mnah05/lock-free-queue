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

	fmt.Println("queue is empty")
}
