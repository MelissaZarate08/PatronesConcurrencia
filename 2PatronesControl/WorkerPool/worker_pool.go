package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// tarea simula una petición HTTP; aquí solo duerme y devuelve un "status"
func fetchSim(url string) string {
	time.Sleep(time.Duration(100+rand.Intn(400)) * time.Millisecond)
	return fmt.Sprintf("200 OK from %s", url)
}

func worker(id int, jobs <-chan string, results chan<- string, wg *sync.WaitGroup) {
	defer wg.Done()
	for url := range jobs {
		// procesa el "trabajo"
		res := fetchSim(url)
		results <- fmt.Sprintf("worker %d -> %s", id, res)
	}
}

func main() {
	rand.Seed(time.Now().UnixNano())
	numWorkers := 3                   // número fijo de workers
	jobs := make(chan string, 10)     // cola de tareas
	results := make(chan string, 10)  // resultados
	var wg sync.WaitGroup

	// lanzar workers
	for w := 1; w <= numWorkers; w++ {
		wg.Add(1)
		go worker(w, jobs, results, &wg)
	}

	// enviar trabajos (simulando URLs)
	go func() {
		urls := []string{"a.com", "b.com", "c.com", "d.com", "e.com", "f.com"}
		for _, u := range urls {
			jobs <- u
		}
		close(jobs)
	}()

	// recoger resultados en goroutine separada
	go func() {
		wg.Wait()      // esperar a que todos los workers terminen
		close(results) // cerrar canal de resultados
	}()

	// consumir resultados
	for r := range results {
		fmt.Println("Result:", r)
	}
	fmt.Println("Worker pool finished.")
}
