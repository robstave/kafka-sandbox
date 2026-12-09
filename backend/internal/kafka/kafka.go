package kafka

import (
	"context"
	"fmt"
	"time"

	kafkago "github.com/segmentio/kafka-go"
)

const (
	Topic            = "sandbox-events"
	PartitionCount   = 3
	ConsumerGroup    = "sandbox-web-consumer"
	replicationCount = 1
)

type keyBalancer struct {
	keyed   kafkago.Hash
	unkeyed kafkago.RoundRobin
}

func (b *keyBalancer) Balance(message kafkago.Message, partitions ...int) int {
	if len(message.Key) == 0 {
		return b.unkeyed.Balance(message, partitions...)
	}
	return b.keyed.Balance(message, partitions...)
}

func NewWriter(broker string) *kafkago.Writer {
	return &kafkago.Writer{
		Addr:         kafkago.TCP(broker),
		Topic:        Topic,
		Balancer:     &keyBalancer{},
		RequiredAcks: kafkago.RequireAll,
		BatchTimeout: 20 * time.Millisecond,
	}
}

func NewReader(broker string) *kafkago.Reader {
	return kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:     []string{broker},
		Topic:       Topic,
		GroupID:     ConsumerGroup,
		StartOffset: kafkago.FirstOffset,
		MaxWait:     500 * time.Millisecond,
	})
}

func EnsureTopic(ctx context.Context, broker string) error {
	return withBroker(ctx, broker, func(conn *kafkago.Conn) error {
		return conn.CreateTopics(kafkago.TopicConfig{
			Topic:             Topic,
			NumPartitions:     PartitionCount,
			ReplicationFactor: replicationCount,
		})
	})
}

func CheckTopic(ctx context.Context, broker string) error {
	return withBroker(ctx, broker, func(conn *kafkago.Conn) error {
		partitions, err := conn.ReadPartitions(Topic)
		if err != nil {
			return err
		}
		if len(partitions) != PartitionCount {
			return fmt.Errorf("topic %s has %d partitions, expected %d", Topic, len(partitions), PartitionCount)
		}
		for _, partition := range partitions {
			if len(partition.Replicas) != replicationCount || partition.Leader.ID < 0 {
				return fmt.Errorf("partition %d of %s has unexpected replicas or no leader", partition.ID, Topic)
			}
		}
		return nil
	})
}

func withBroker(ctx context.Context, broker string, action func(*kafkago.Conn) error) error {
	conn, err := kafkago.DialContext(ctx, "tcp", broker)
	if err != nil {
		return err
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return err
		}
	}
	return action(conn)
}
