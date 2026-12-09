package store

import "sync"

type Message struct {
	ID         string `json:"id"`
	Partition  int    `json:"partition"`
	Offset     int64  `json:"offset"`
	Key        string `json:"key"`
	Payload    string `json:"payload"`
	ConsumedAt string `json:"consumed_at"`
}

type RingBuffer struct {
	mu    sync.RWMutex
	rows  [50]Message
	count int
	next  int
}

func (b *RingBuffer) Append(message Message) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.rows[b.next] = message
	b.next = (b.next + 1) % len(b.rows)
	b.count = min(b.count+1, len(b.rows))
}

func (b *RingBuffer) Snapshot() []Message {
	b.mu.RLock()
	defer b.mu.RUnlock()

	messages := make([]Message, b.count)
	for i := range messages {
		index := (b.next - 1 - i + len(b.rows)) % len(b.rows)
		messages[i] = b.rows[index]
	}
	return messages
}
