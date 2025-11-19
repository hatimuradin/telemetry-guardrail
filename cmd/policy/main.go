package main

import (
	"context"
	"log"
	"sync"

	"telemetry/config"
	"telemetry/internal/platform/bus"
	"telemetry/internal/platform/storage"
	"telemetry/internal/policy/api"
	"telemetry/internal/policy/domain"

	"github.com/go-redis/redis/v8"
)

func main() {
	cfg := config.Load()

	ctx := context.Background()

	dbRepo, err := storage.NewPostgresRepo(cfg.PostgresDSN)
	if err != nil {
		log.Fatalf("failed to initialize postgres repo: %v", err)
	}

	redisClient := redis.NewClient(&redis.Options{
		Addr:     cfg.RedisAddr,
		Password: "",
		DB:       0,
	})

	if err := redisClient.Ping(ctx).Err(); err != nil {
		log.Fatalf("failed to connect to Redis: %v", err)
	}

	policyRepo := domain.NewPolicyRepo(dbRepo)

	producer := bus.NewProducer(cfg.KafkaBrokers)
	consumer := domain.NewConsumer(cfg.KafkaBrokers, "telemetry.events", "policy-group", producer, *policyRepo, redisClient)

	// API handler and router
	handler := api.NewHandler(policyRepo)
	router := api.SetupRouter(handler)

	var wg sync.WaitGroup
	wg.Add(2)

	// Start policy consumer
	go func() {
		defer wg.Done()
		log.Println("[policy] consumer starting...")
		consumer.Start(ctx)
	}()

	// Start API server
	go func() {
		defer wg.Done()
		log.Printf("[policy] API listening on %s...", cfg.APIPort)
		if err := router.Run(cfg.APIPort); err != nil {
			log.Fatalf("failed to start API server: %v", err)
		}
	}()

	wg.Wait()
}
