package main

import (
	"fmt"
	"sync"
	"time"
)

// Broker sencillo: mantiene suscriptores por ID con canales
type Broker struct {
	mu          sync.RWMutex
	subscribers map[int]chan string
	nextID      int
}

func NewBroker() *Broker {
	return &Broker{subscribers: make(map[int]chan string)}
}

// Subscribe retorna un canal para recibir mensajes y una función unsubscribe
func (b *Broker) Subscribe() (int, <-chan string, func()) {
	b.mu.Lock()
	defer b.mu.Unlock()
	id := b.nextID
	ch := make(chan string, 4) // buffer para evitar bloqueo inmediato
	b.subscribers[id] = ch
	b.nextID++
	unsubscribe := func() {
		b.mu.Lock()
		if c, ok := b.subscribers[id]; ok {
			close(c)
			delete(b.subscribers, id)
		}
		b.mu.Unlock()
	}
	return id, ch, unsubscribe
}

// Publish envía mensaje a todos los suscriptores (non-blocking: descarta si buffer lleno)
func (b *Broker) Publish(msg string) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	for _, ch := range b.subscribers {
		select {
		case ch <- msg:
		default:
			// si el buffer del suscriptor está lleno, descartamos (o se podría enviar en goroutine)
		}
	}
}

func main() {
	b := NewBroker()

	// Suscriptor A
	_, chA, unsubA := b.Subscribe()
	go func() {
		for m := range chA {
			fmt.Println("A received:", m)
		}
		fmt.Println("A unsubscribed")
	}()

	// Suscriptor B
	_, chB, unsubB := b.Subscribe()
	go func() {
		for m := range chB {
			fmt.Println("B received:", m)
		}
		fmt.Println("B unsubscribed")
	}()

	// Publicar eventos
	b.Publish("event 1")
	time.Sleep(100 * time.Millisecond)
	b.Publish("event 2")

	// desuscribir A y publicar más
	time.Sleep(100 * time.Millisecond)
	unsubA()
	b.Publish("event 3")

	time.Sleep(100 * time.Millisecond)
	unsubB()
	time.Sleep(100 * time.Millisecond)
}
