package ingesttests

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	api "telemetry/internal/ingest/api"
	"telemetry/internal/ingest/events"
	"telemetry/internal/platform/bus"
	"telemetry/internal/platform/storage"

	"github.com/gin-gonic/gin"
	"github.com/segmentio/kafka-go"
)

// TestPostEvents_Integration performs a full integration test
// with real DB and Kafka (using Docker container)
func TestPostEvents_Integration(t *testing.T) {
	// --- 1: Start REAL SERVICES (Kafka + DB) ---
	kafkaBroker := "localhost:9092" // container mapping
	postgresURL := "postgres://pguser:pgpass@localhost:5435/telemetry?sslmode=disable"

	producer := bus.NewProducer([]string{kafkaBroker})
	dbRepo, err := storage.NewPostgresRepo(postgresURL)
	if err != nil {
		t.Fatalf("cannot connect db: %v", err)
	}
	evtRepo := events.NewPostgresRepo(dbRepo)

	// --- 2: Start real handler ---
	handler := api.NewHandler(producer, evtRepo, "TEST_API_KEY", "test-telemetry.events")

	// --- 3: Start Gin router ---
	router := gin.Default()
	router.POST("/events", handler.PostEvents)

	// --- 4: Prepare request payload ---
	payload := []map[string]interface{}{
		{"service_id": "svc1", "foo": "bar"},
	}
	body, _ := json.Marshal(payload)

	req := httptest.NewRequest("POST", "/events", bytes.NewBuffer(body))
	req.Header.Set("x-api-key", "TEST_API_KEY")
	req.Header.Set("Content-Type", "application/json")

	w := httptest.NewRecorder()

	// --- 5: Perform request ---
	router.ServeHTTP(w, req)

	// --- 6: Assert HTTP response ---
	if w.Code != http.StatusOK {
		t.Fatalf("Expected 200, got %d", w.Code)
	}

	// --- 7: Poll Kafka and verify message exists ---
	received, err := waitForKafkaMessage(t, "test-telemetry.events", kafkaBroker, "svc1", 10*time.Second)
	if err != nil {
		t.Fatalf("Error reading Kafka message: %v", err)
	}

	if len(received) == 0 {
		t.Fatal("Kafka message was empty")
	}

	// --- 8: Verify Kafka message content ---
	var data map[string]interface{}
	if err := json.Unmarshal(received, &data); err != nil {
		t.Fatalf("Invalid JSON from Kafka: %v", err)
	}

	if data["foo"] != "bar" {
		t.Fatalf("Expected foo=bar in Kafka, got: %v", data)
	}
}

func waitForKafkaMessage(t *testing.T, topic, broker, expectedKey string, timeout time.Duration) ([]byte, error) {
	t.Helper()

	// Use unique group ID to avoid offset issues
	groupID := fmt.Sprintf("test-group-%d", time.Now().UnixNano())

	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  []string{broker},
		Topic:    topic,
		GroupID:  groupID,
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	defer r.Close()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	for {
		msg, err := r.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				t.Log("Timeout reached while waiting for Kafka message")
				return nil, ctx.Err()
			}
			return nil, err
		}

		t.Logf("Received Kafka message: key=%s value=%s", string(msg.Key), string(msg.Value))

		// If expectedKey is set, only return when key matches
		if expectedKey == "" || string(msg.Key) == expectedKey {
			return msg.Value, nil
		}
	}
}
