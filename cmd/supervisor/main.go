package main

import (
	"context"
	"log"
	"sync"
	"time"

	"telemetry/config"
	"telemetry/internal/platform/storage"
	"telemetry/internal/superviser/domain"
)

func main() {
	cfg := config.Load()

	dbRepo, err := storage.NewPostgresRepo(cfg.PostgresDSN)
	if err != nil {
		log.Fatalf("postgres init error: %v", err)
	}

	repo := domain.NewSupervisorRepo(dbRepo)

	supervisor := domain.NewSupervisor(
		cfg.KafkaBrokers,
		cfg.KafkaTopicCommand,
		"superviser-group",
		repo,
		3,             // K = max failures before pause
		5*time.Minute, // T window
	)

	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		log.Println("[superviser] starting...")
		supervisor.Start(context.Background())
	}()

	wg.Wait()
}
