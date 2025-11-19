package main

import (
	"log"
	"os"

	"telemetry/internal/mock-service/api"
)

func main() {
	handler := &api.Handler{}

	r := api.SetupRouter(handler)

	port := os.Getenv("API_PORT")

	log.Printf("mock-service running on port %s", port)

	if err := r.Run(":" + port); err != nil {
		log.Fatalf("failed to start server: %v", err)
	}
}
