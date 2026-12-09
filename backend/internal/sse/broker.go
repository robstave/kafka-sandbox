package sse

import "sync"

type Broker struct {
	mu      sync.Mutex
	clients map[chan struct{}]struct{}
}

func NewBroker() *Broker {
	return &Broker{clients: make(map[chan struct{}]struct{})}
}

func (b *Broker) Subscribe() (<-chan struct{}, func()) {
	client := make(chan struct{}, 128)
	b.mu.Lock()
	b.clients[client] = struct{}{}
	b.mu.Unlock()

	return client, func() {
		b.mu.Lock()
		delete(b.clients, client)
		b.mu.Unlock()
	}
}

func (b *Broker) Publish() {
	b.mu.Lock()
	defer b.mu.Unlock()

	for client := range b.clients {
		select {
		case client <- struct{}{}:
		default:
		}
	}
}

func (b *Broker) Count() int {
	b.mu.Lock()
	defer b.mu.Unlock()

	return len(b.clients)
}
