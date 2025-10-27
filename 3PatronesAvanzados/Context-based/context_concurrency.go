package main

import (
	"context"
	"fmt"
	"time"
)

func worker(ctx context.Context, id int) {
	for {
		select {
		case <-ctx.Done():
			fmt.Printf("worker %d: cancelado (%v)\n", id, ctx.Err())
			return
		default:
			// simular trabajo
			fmt.Printf("worker %d: trabajando\n", id)
			time.Sleep(200 * time.Millisecond)
		}
	}
}

func main() {
	// contexto padre con timeout general
	parentCtx, parentCancel := context.WithTimeout(context.Background(), 900*time.Millisecond)
	defer parentCancel()

	// hijo con cancel individual (ejemplo de jerarquía)
	childCtx, childCancel := context.WithCancel(parentCtx)
	defer childCancel()

	go worker(childCtx, 1)
	go worker(parentCtx, 2) // este escucha al parent directly

	// cancelar explícitamente el child después de 500ms
	time.AfterFunc(500*time.Millisecond, func() {
		fmt.Println("main: cancelando child")
		childCancel()
	})

	// esperar hasta que el parentCtx expire o se cancele
	<-parentCtx.Done()
	fmt.Println("main: parent finalizado:", parentCtx.Err())
}
