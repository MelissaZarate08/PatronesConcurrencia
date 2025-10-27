package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"
)

func worker(id int, jobs <-chan int, quit <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	for {
		select {
		case j, ok := <-jobs:
			if !ok {
				fmt.Println("worker", id, "jobs closed")
				return
			}
			fmt.Printf("worker %d processing %d\n", id, j)
			time.Sleep(time.Duration(100+rand.Intn(200)) * time.Millisecond)
		case <-quit:
			fmt.Printf("worker %d: quitting\n", id)
			return
		}
	}
}

type Controller struct {
	jobs       chan int
	quitSignals []chan struct{}
	mu         sync.Mutex
	wg         sync.WaitGroup
}

func NewController(buffer int) *Controller {
	return &Controller{jobs: make(chan int, buffer)}
}

func (c *Controller) AddWorker() {
	c.mu.Lock()
	quit := make(chan struct{})
	id := len(c.quitSignals) + 1
	c.quitSignals = append(c.quitSignals, quit)
	c.wg.Add(1)
	go worker(id, c.jobs, quit, &c.wg)
	c.mu.Unlock()
	fmt.Println("Added worker", id)
}

func (c *Controller) RemoveWorker() {
	c.mu.Lock()
	if len(c.quitSignals) == 0 {
		c.mu.Unlock()
		return
	}
	// señalamos al último worker a terminar
	last := len(c.quitSignals) - 1
	close(c.quitSignals[last])
	c.quitSignals = c.quitSignals[:last]
	c.mu.Unlock()
	fmt.Println("Removed a worker")
}

func (c *Controller) Close() {
	// cerrar jobs y esperar workers
	close(c.jobs)
	// señalamos a todos para que terminen (por si están bloqueados en select quit)
	c.mu.Lock()
	for _, q := range c.quitSignals {
		close(q)
	}
	c.mu.Unlock()
	c.wg.Wait()
}

func main() {
	rand.Seed(time.Now().UnixNano())
	ctrl := NewController(20)

	// iniciar con 2 workers
	ctrl.AddWorker()
	ctrl.AddWorker()

	// productor: genera trabajo a ritmo variable
	go func() {
		for i := 1; i <= 30; i++ {
			ctrl.jobs <- i
			time.Sleep(time.Duration(50+rand.Intn(150)) * time.Millisecond)
		}
	}()

	// controlador simple: cada 300ms mira backlog y escala
	go func() {
		for i := 0; i < 12; i++ {
			time.Sleep(300 * time.Millisecond)
			backlog := len(ctrl.jobs)
			fmt.Println("backlog:", backlog)
			if backlog > 8 {
				ctrl.AddWorker()
			} else if backlog < 3 {
				ctrl.RemoveWorker()
			}
		}
		// cerrar control al final
		ctrl.Close()
	}()

	// esperar a que todos terminen
	time.Sleep(6 * time.Second)
	fmt.Println("controller finished")
}
