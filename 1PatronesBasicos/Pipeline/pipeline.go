package main

import (
	"context"
	"fmt"
	"time"
)

// stage: genera números y los envía por un canal
func gen(ctx context.Context, nums ...int) <-chan int {
	out := make(chan int)
	go func() {
		defer close(out)
		for _, n := range nums {
			select {
			case <-ctx.Done():
				return
			case out <- n:
			}
		}
	}()
	return out
}

// stage: duplica números
func doubler(ctx context.Context, in <-chan int) <-chan int {
	out := make(chan int)
	go func() {
		defer close(out)
		for n := range in {
			select {
			case <-ctx.Done():
				return
			case out <- n * 2:
			}
		}
	}()
	return out
}

// stage: suma 1 a cada número
func incrementer(ctx context.Context, in <-chan int) <-chan int {
	out := make(chan int)
	go func() {
		defer close(out)
		for n := range in {
			select {
			case <-ctx.Done():
				return
			case out <- n + 1:
			}
		}
	}()
	return out
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// construir pipeline: gen -> doubler -> incrementer
	stage1 := gen(ctx, 1, 2, 3, 4, 5)
	stage2 := doubler(ctx, stage1)
	stage3 := incrementer(ctx, stage2)

	// recoger resultados
	for r := range stage3 {
		fmt.Println("Pipeline result:", r)
	}
	fmt.Println("Pipeline finished.")
}
