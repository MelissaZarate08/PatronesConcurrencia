package main

import (
	"context"
	"fmt"
	"time"
)

// Future es un contenedor que entregará un valor T o un error.
type Future[T any] struct {
	result chan result[T]
}

type result[T any] struct {
	value T
	err   error
}

// NewFuture lanza la función fn en background y devuelve un Future.
func NewFuture[T any](fn func() (T, error)) *Future[T] {
	f := &Future[T]{result: make(chan result[T], 1)}
	go func() {
		v, err := fn()
		f.result <- result[T]{value: v, err: err}
	}()
	return f
}

// Get espera el resultado o retorna si el contexto se cancela.
func (f *Future[T]) Get(ctx context.Context) (T, error) {
	select {
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	case r := <-f.result:
		return r.value, r.err
	}
}

func slowComputation(x int) (int, error) {
	time.Sleep(500 * time.Millisecond)
	return x * x, nil
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
	defer cancel()

	// iniciar 2 futures
	f1 := NewFuture(func() (int, error) { return slowComputation(3) })
	f2 := NewFuture(func() (int, error) { return slowComputation(5) })

	// obtener resultados cuando estén disponibles
	v1, err1 := f1.Get(ctx)
	if err1 != nil {
		fmt.Println("f1 error:", err1)
	} else {
		fmt.Println("f1 result:", v1)
	}

	v2, err2 := f2.Get(ctx)
	if err2 != nil {
		fmt.Println("f2 error:", err2)
	} else {
		fmt.Println("f2 result:", v2)
	}
}
