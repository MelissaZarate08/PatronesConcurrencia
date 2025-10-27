package main

import (
	"fmt"
	"math/rand"
	"time"
)

// worker que a veces panic
func fragileWorker(id int) {
	fmt.Printf("worker %d: starting\n", id)
	// simular trabajo y posibilidad de panic
	time.Sleep(200 * time.Millisecond)
	if rand.Float32() < 0.4 {
		panic(fmt.Sprintf("worker %d: panic falló!", id))
	}
	fmt.Printf("worker %d: finished normally\n", id)
}

func supervise(id int, stop <-chan struct{}) {
	backoff := 100 * time.Millisecond
	for {
		select {
		case <-stop:
			fmt.Printf("supervisor %d: stop recibido\n", id)
			return
		default:
			// lanzar worker protegido contra panic
			func() {
				defer func() {
					if r := recover(); r != nil {
						fmt.Printf("supervisor %d: recovered from panic: %v\n", id, r)
					}
				}()
				fragileWorker(id)
			}()

			// si llegamos aquí, worker terminó (normal o recover). aplicar backoff antes de reiniciar.
			fmt.Printf("supervisor %d: reiniciando en %v\n", id, backoff)
			time.Sleep(backoff)
			// aumentar backoff hasta un límite
			if backoff < 1600*time.Millisecond {
				backoff *= 2
			}
		}
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())
	stop := make(chan struct{})

	go supervise(1, stop)

	// dejar correr unos segundos y luego detener supervisor
	time.Sleep(4 * time.Second)
	close(stop)
	time.Sleep(200 * time.Millisecond)
	fmt.Println("main: terminado")
}
