package events

import (
	"context"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader *kafka.Reader
	repo   TelemetryRepo
}

func NewConsumer(brokers []string, topic, groupID string, repo TelemetryRepo) *Consumer {
	return &Consumer{
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers: brokers,
			Topic:   topic,
			GroupID: groupID,
		}),
		repo: repo,
	}
}

func (c *Consumer) Start(ctx context.Context) {
	for {
		msg, err := c.reader.ReadMessage(ctx)
		if err != nil {
			log.Printf("kafka read error: %v", err)
			time.Sleep(time.Second)
			continue
		}

		evt, err := ParseTelemetryJSON(msg.Value) // parse message to TelemetryEvent
		if err != nil {
			log.Printf("parse error: %v", err)
			continue
		}

		if err := c.repo.Save(evt); err != nil {
			log.Printf("save event error: %v", err)
		}
	}
}
