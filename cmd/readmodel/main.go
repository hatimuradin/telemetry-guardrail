package main

import (
	"context"
	"log"
	"sync"

	"telemetry/config"
	"telemetry/internal/platform/storage"
	"telemetry/internal/readmodel/api"
	"telemetry/internal/readmodel/domain"
)

func main() {
	cfg := config.Load()

	dbRepo, err := storage.NewPostgresRepo(cfg.PostgresDSN)
	if err != nil {
		log.Fatalf("postgres init error: %v", err)
	}

	evtRepo := domain.NewPostgresRepo(dbRepo)

	consumer := domain.NewConsumer(cfg.KafkaBrokers, cfg.KafkaTopicEvents, "readmodel-group-1", evtRepo)

	handler := api.NewHandler(*evtRepo, cfg.APIKey, cfg.KafkaTopicEvents)

	r := api.SetupRouter(handler)

	var wg sync.WaitGroup
	wg.Add(2)

	// Start Kafka consumer in a goroutine
	go func() {
		defer wg.Done()
		log.Println("Starting ingest consumer...")
		consumer.Start(context.Background())
	}()

	// Start API in a goroutine
	go func() {
		defer wg.Done()
		log.Printf("Starting API on %s...", cfg.APIPort)
		if err := r.Run(cfg.APIPort); err != nil {
			log.Fatalf("api error: %v", err)
		}
	}()

	wg.Wait()
}
