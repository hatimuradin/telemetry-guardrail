package events

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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

		evt.EventID = DigestEvent(*evt)
		if err := c.repo.Save(evt); err != nil {
			log.Printf("save event error: %v", err)
		}
	}
}

func DigestEvent(evt TelemetryEvent) string {
	h := sha256.New()
	h.Write([]byte(evt.ServiceID))
	h.Write([]byte(evt.TS.String()))
	b, _ := json.Marshal(evt.Metrics)
	h.Write(b)
	return hex.EncodeToString(h.Sum(nil))
}
