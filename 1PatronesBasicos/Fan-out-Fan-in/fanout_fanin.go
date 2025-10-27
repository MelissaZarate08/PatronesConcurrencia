package main

import (
	"fmt"
	"sync"
	"time"
)

// worker recibe trabajos de jobs y envía resultados a results
func worker(id int, jobs <-chan int, results chan<- int, wg *sync.WaitGroup) {
	defer wg.Done()
	for j := range jobs {
		// simular trabajo costoso
		time.Sleep(time.Duration(100+id*50) * time.Millisecond)
		res := j * 2
		fmt.Printf("worker %d processed job %d -> %d\n", id, j, res)
		results <- res
	}
}

func main() {
	jobs := make(chan int)
	results := make(chan int)
	var wg sync.WaitGroup

	// fan-out: lanzar varios workers
	numWorkers := 3
	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)
		go worker(w, jobs, results, &wg)
	}

	// enviar trabajos (productor)
	go func() {
		for i := 1; i <= 6; i++ {
			jobs <- i
		}
		close(jobs) // no más trabajos
	}()

	// fan-in: recolectar resultados en paralelo a un goroutine que espera a los workers
	go func() {
		wg.Wait()  // esperar a que todos los workers terminen
		close(results)
	}()

	// consumir resultados desde el canal results (único punto de recolección)
	for r := range results {
		fmt.Println("Result received:", r)
	}
	fmt.Println("All results processed.")
}
