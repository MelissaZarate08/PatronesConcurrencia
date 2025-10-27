package main

import (
	"fmt"
	"sync"
	"time"
)

// Barrier sincroniza N goroutines; cuando todas llaman Wait, libera a todas.
type Barrier struct {
	n     int
	count int
	mutex sync.Mutex
	cond  *sync.Cond
}

func NewBarrier(n int) *Barrier {
	b := &Barrier{n: n}
	b.cond = sync.NewCond(&b.mutex)
	return b
}

func (b *Barrier) Wait() {
	b.mutex.Lock()
	b.count++
	if b.count == b.n {
		// última goroutine llegada: reset y notificar a las demás
		b.count = 0
		b.cond.Broadcast()
		b.mutex.Unlock()
		return
	}
	// esperar hasta que se llame Broadcast
	b.cond.Wait()
	b.mutex.Unlock()
}

func worker(id int, b *Barrier) {
	fmt.Printf("worker %d: fase 1\n", id)
	time.Sleep(time.Duration(id) * 100 * time.Millisecond) // trabajo variable
	fmt.Printf("worker %d: esperando en la barrera\n", id)
	b.Wait() // todas las goroutines esperan aquí
	fmt.Printf("worker %d: fase 2 (todas avanzaron)\n", id)
}

func main() {
	n := 4
	b := NewBarrier(n)
	for i := 1; i <= n; i++ {
		go worker(i, b)
	}
	// esperar para que ejemplo termine
	time.Sleep(2 * time.Second)
}
