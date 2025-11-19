package main

import (
	"context"
	"log"
	"sync"

	"telemetry/config"
	"telemetry/internal/ingest/api"
	"telemetry/internal/ingest/events"
	"telemetry/internal/platform/bus"
	"telemetry/internal/platform/storage"
)

func main() {
	cfg := config.Load()

	dbRepo, err := storage.NewPostgresRepo(cfg.PostgresDSN)
	if err != nil {
		log.Fatalf("postgres init error: %v", err)
	}

	evtRepo := events.NewPostgresRepo(dbRepo)

	producer := bus.NewProducer(cfg.KafkaBrokers)

	consumer := events.NewConsumer(cfg.KafkaBrokers, cfg.KafkaTopicEvents, "ingest-group-2", evtRepo)

	handler := api.NewHandler(producer, evtRepo, cfg.APIKey, cfg.KafkaTopicEvents)

	r := api.SetupRouter(handler)

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		log.Println("Starting ingest consumer...")
		consumer.Start(context.Background())
	}()

	go func() {
		defer wg.Done()
		log.Printf("Starting API on %s...", cfg.APIPort)
		if err := r.Run(cfg.APIPort); err != nil {
			log.Fatalf("api error: %v", err)
		}
	}()

	wg.Wait()
}
