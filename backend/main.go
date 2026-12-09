package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/robstave/kafka-sandbox/backend/internal/kafka"
	"github.com/robstave/kafka-sandbox/backend/internal/sse"
	"github.com/robstave/kafka-sandbox/backend/internal/store"
	kafkago "github.com/segmentio/kafka-go"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	broker := os.Getenv("KAFKA_BROKER")
	if broker == "" {
		broker = "localhost:9094"
	}
	if err := prepareTopic(ctx, broker); err != nil {
		return fmt.Errorf("prepare Kafka topic: %w", err)
	}

	writer := kafka.NewWriter(broker)
	defer writer.Close()
	reader := kafka.NewReader(broker)
	defer reader.Close()

	app := &sandbox{
		broker: broker,
		writer: writer,
		recent: &store.RingBuffer{},
		events: sse.NewBroker(),
	}
	consumerCtx, stopConsumer := context.WithCancel(ctx)
	consumerDone := make(chan struct{})
	go func() {
		defer close(consumerDone)
		app.consume(consumerCtx, reader)
	}()
	defer func() {
		stopConsumer()
		<-consumerDone
	}()

	server := &http.Server{
		Addr:              "0.0.0.0:8333",
		Handler:           app.routes(),
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext:       func(net.Listener) context.Context { return ctx },
	}
	serverErr := make(chan error, 1)
	go func() {
		log.Printf("Kafka Sandbox listening on %s", server.Addr)
		serverErr <- server.ListenAndServe()
	}()

	select {
	case err := <-serverErr:
		return err
	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdownCtx); err != nil {
			_ = server.Close()
			return err
		}
		return nil
	}
}

func prepareTopic(ctx context.Context, broker string) error {
	startup, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	if err := kafka.EnsureTopic(startup, broker); err != nil {
		return err
	}
	for {
		attempt, cancel := context.WithTimeout(startup, 2*time.Second)
		err := kafka.CheckTopic(attempt, broker)
		cancel()
		if err == nil {
			return nil
		}
		select {
		case <-startup.Done():
			return err
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func (app *sandbox) consume(ctx context.Context, reader *kafkago.Reader) {
	for ctx.Err() == nil {
		message, err := reader.ReadMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || ctx.Err() != nil {
				return
			}
			log.Printf("read Kafka message: %v", err)
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
			continue
		}

		app.recent.Append(store.Message{
			ID:         fmt.Sprintf("%d-%d", message.Partition, message.Offset),
			Partition:  message.Partition,
			Offset:     message.Offset,
			Key:        string(message.Key),
			Payload:    string(message.Value),
			ConsumedAt: time.Now().Format("15:04:05.000"),
		})
		app.events.Publish()
	}
}
