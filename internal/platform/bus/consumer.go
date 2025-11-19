package bus

import (
	"context"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// HandlerFunc defines signature for message handlers.
type HandlerFunc func(kafka.Message) error

// Consumer represents a Kafka consumer for one topic.
type Consumer struct {
	reader     *kafka.Reader
	topic      string
	group      string
	handlers   []HandlerFunc // multiple handlers per topic
	maxRetries int
	retryDelay time.Duration
}

// NewConsumer creates a new consumer instance.
func NewConsumer(brokers []string, topic, groupID string) *Consumer {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		GroupID:        groupID,
		Topic:          topic,
		MinBytes:       1,
		MaxBytes:       10e6,
		CommitInterval: 0, // manual commit
	})

	return &Consumer{
		reader:     r,
		topic:      topic,
		group:      groupID,
		maxRetries: 5,
		retryDelay: 2 * time.Second,
		handlers:   []HandlerFunc{},
	}
}

// Register attaches a handler (fan-out)
func (c *Consumer) Register(h HandlerFunc) {
	c.handlers = append(c.handlers, h)
}

// FetchMessage fetches one message from Kafka (no commit yet)
func (c *Consumer) FetchMessage(ctx context.Context) (kafka.Message, error) {
	m, err := c.reader.FetchMessage(ctx)
	if err != nil {
		if ctx.Err() != nil {
			log.Printf("Kafka consumer for %s stopped", c.topic)
		} else {
			log.Printf("Kafka fetch error: %v", err)
		}
		return m, err
	}
	return m, nil
}

// HandleMessage processes a single message through all registered handlers with retries
func (c *Consumer) HandleMessage(ctx context.Context, m kafka.Message) error {
	for _, handler := range c.handlers {
		if err := c.processWithRetry(ctx, handler, m); err != nil {
			log.Printf("Message permanently failed after retries key=%s: %v", string(m.Key), err)
			return err
		}
	}
	return nil
}

// CommitMessage manually commits a message
func (c *Consumer) CommitMessage(ctx context.Context, m kafka.Message) error {
	if err := c.reader.CommitMessages(ctx, m); err != nil {
		log.Printf("Commit failed for key=%s: %v", string(m.Key), err)
		return err
	}
	return nil
}

// processWithRetry retries failed handler logic without losing messages
func (c *Consumer) processWithRetry(
	ctx context.Context,
	handler HandlerFunc,
	m kafka.Message,
) error {

	for attempt := 1; attempt <= c.maxRetries; attempt++ {
		err := handler(m)
		if err == nil {
			return nil
		}

		log.Printf("Handler failed (attempt %d/%d) for key=%s: %v",
			attempt, c.maxRetries, string(m.Key), err)

		time.Sleep(c.retryDelay)
	}

	return context.DeadlineExceeded
}

// Close closes the Kafka reader
func (c *Consumer) Close() error {
	log.Printf("Closing consumer for topic=%s", c.topic)
	return c.reader.Close()
}
