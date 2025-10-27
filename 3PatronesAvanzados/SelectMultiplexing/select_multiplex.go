package main

import (
	"fmt"
	"math/rand"
	"time"
)

func producer(name string, out chan<- int) {
	for i := 0; i < 5; i++ {
		time.Sleep(time.Duration(rand.Intn(300)) * time.Millisecond)
		out <- i
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())
	a := make(chan int)
	b := make(chan int)

	// lanzar dos productores
	go producer("A", a)
	go producer("B", b)

	timeout := time.After(1 * time.Second) // canal que se activa tras 1s

	for {
		select {
		case v, ok := <-a:
			if !ok {
				a = nil // marcar canal inactivo para el select
				continue
			}
			fmt.Println("from a:", v)
		case v, ok := <-b:
			if !ok {
				b = nil
				continue
			}
			fmt.Println("from b:", v)
		case <-timeout:
			fmt.Println("timeout: no más espera")
			return
		default:
			// no hay datos ahora mismo; evitamos busy-wait con pequeño sleep
			time.Sleep(20 * time.Millisecond)
		}

		// si ambos canales son nil, podemos terminar
		if a == nil && b == nil {
			fmt.Println("todos los productores terminaron")
			return
		}
	}
}
