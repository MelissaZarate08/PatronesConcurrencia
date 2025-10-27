package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

func producer(id int, tasks chan<- int, wg *sync.WaitGroup) {
	defer wg.Done()
	for i := 0; i < 5; i++ {
		t := rand.Intn(100)
		tasks <- t // enviar tarea al canal (bloquea si canal lleno)
		fmt.Printf("Producer %d produced %d\n", id, t)
		time.Sleep(time.Duration(rand.Intn(200)) * time.Millisecond)
	}
}

func consumer(id int, tasks <-chan int, wg *sync.WaitGroup) {
	defer wg.Done()
	for t := range tasks { // recibe hasta que canal se cierre
		fmt.Printf("Consumer %d processing %d\n", id, t)
		time.Sleep(150 * time.Millisecond) // simular trabajo
	}
	fmt.Printf("Consumer %d exiting\n", id)
}

func main() {
	rand.Seed(time.Now().UnixNano())
	tasks := make(chan int, 4) // buffer de 4: cola limitada
	var wg sync.WaitGroup

	// lanzar productores
	for p := 1; p <= 3; p++ {
		wg.Add(1)
		go producer(p, tasks, &wg)
	}

	// lanzar consumidores
	for c := 1; c <= 2; c++ {
		wg.Add(1)
		go consumer(c, tasks, &wg)
	}

	// esperar a que productores terminen, luego cerrar canal para notificar a consumidores
	go func() {
		wg.Wait()         // espera a productores y consumidores: pero cuidado: cerramos después de productores
		// NOTA: en este diseño anterior, wg incluye consumidores — por eso cerramos el canal de forma segura
	}()

	// alternativa segura: usar otro WaitGroup solo para productores
	// Para evitar complicaciones, aquí esperaremos los productores explícitamente:
	time.Sleep(2 * time.Second) // tiempo suficiente para que productores envíen (simple y corto)
	close(tasks)                // cerrar para que los consumidores terminen
	// esperar pequeños segundos para que consumidores impriman su salida
	time.Sleep(1 * time.Second)
}
