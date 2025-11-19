package domain

import (
	"context"
	"encoding/json"
	"log"
	"math"
	"strconv"
	"time"

	"telemetry/internal/platform/bus"
	"telemetry/internal/readmodel/domain"

	"github.com/go-redis/redis/v8"
	"github.com/segmentio/kafka-go"
)

type Consumer struct {
	Reader    *kafka.Reader
	Producer  *bus.Producer
	Repo      PolicyRepo
	Topic     string
	Redis     *redis.Client
	Threshold float64
}

type redisStats struct {
	Count         int
	Mean          float64
	M2            float64
	PauseCounter  int
	ResumeCounter int
}

// NewConsumer creates a new event-driven policy consumer
func NewConsumer(brokers []string, topic, groupID string, p *bus.Producer, repo PolicyRepo, redisClient *redis.Client) *Consumer {
	return &Consumer{
		Reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers: brokers,
			Topic:   topic,
			GroupID: groupID,
		}),
		Producer: p,
		Repo:     repo,
		Topic:    topic,
		Redis:    redisClient,
	}
}

// Start listens to Kafka messages and evaluates each event
func (c *Consumer) Start(ctx context.Context) {
	for {
		msg, err := c.Reader.ReadMessage(ctx)
		if err != nil {
			log.Println("[policy] error reading message:", err)
			continue
		}

		var event domain.TelemetryEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			log.Println("[policy] failed to unmarshal event:", err)
			continue
		}

		c.evaluateEvent(ctx, event)
	}
}

// evaluateEvent processes a single event and updates Redis stats
func (c *Consumer) evaluateEvent(ctx context.Context, e domain.TelemetryEvent) {
	serviceKey := e.ServiceID

	cfg, err := c.Repo.GetConfig()
	if err != nil {
		log.Println("[policy] failed to load config:", err)
		return
	}

	stats, err := c.loadStats(ctx, serviceKey)
	if err != nil {
		log.Println("[policy] redis load error:", err)
		return
	}

	serviceStatus, err := c.Repo.GetStatusByServiceID(ctx, serviceKey)
	if err != nil {
		log.Println("[policy] retrieve service status error:", err)
		return
	}
	// Compute anomaly score
	score := math.Sqrt(e.Metrics.ErrRate*e.Metrics.ErrRate + e.Metrics.P95MS/10000*e.Metrics.P95MS/10000)

	// Compute z-score
	zScore := 0.0
	if stats.Count > 1 {
		variance := stats.M2 / float64(stats.Count)
		std := math.Sqrt(variance)
		if std > 0 {
			zScore = (score - stats.Mean) / std
		}
	}

	// Update online stats
	stats.Count++
	delta := score - stats.Mean
	stats.Mean += delta / float64(stats.Count)
	stats.M2 += delta * (score - stats.Mean)

	// Determine current event condition
	pauseCondition := e.Metrics.ErrRate > 0.05 || e.Metrics.P95MS > 500 || zScore > cfg.Threshold
	resumeCondition := e.Metrics.ErrRate <= 0.05 && e.Metrics.P95MS <= 500 && zScore <= cfg.Threshold

	// Update counters
	if serviceStatus == "ACTIVE" && pauseCondition {
		stats.PauseCounter++
		stats.ResumeCounter = 0
	} else if serviceStatus == "PAUSED" && resumeCondition {
		stats.ResumeCounter++
		stats.PauseCounter = 0
	}

	if stats.PauseCounter >= cfg.N {
		c.publishPause(e.ServiceID, "threshold exceeded", zScore)
		stats.PauseCounter = 0
	}

	if stats.ResumeCounter >= cfg.M {
		c.publishResume(e.ServiceID, zScore)
		stats.ResumeCounter = 0
	}

	if err := c.saveStats(ctx, serviceKey, stats); err != nil {
		log.Println("[policy] redis save error:", err)
	}
}

// loadStats fetches Redis stats for a service
func (c *Consumer) loadStats(ctx context.Context, key string) (*redisStats, error) {
	vals, err := c.Redis.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, err
	}

	stats := &redisStats{}
	if v, ok := vals["count"]; ok {
		stats.Count, _ = strconv.Atoi(v)
	}
	if v, ok := vals["mean"]; ok {
		stats.Mean, _ = strconv.ParseFloat(v, 64)
	}
	if v, ok := vals["m2"]; ok {
		stats.M2, _ = strconv.ParseFloat(v, 64)
	}
	if v, ok := vals["pause"]; ok {
		stats.PauseCounter, _ = strconv.Atoi(v)
	}
	if v, ok := vals["resume"]; ok {
		stats.ResumeCounter, _ = strconv.Atoi(v)
	}

	return stats, nil
}

// saveStats writes Redis stats for a service
func (c *Consumer) saveStats(ctx context.Context, key string, stats *redisStats) error {
	return c.Redis.HSet(ctx, key, map[string]interface{}{
		"count":  stats.Count,
		"mean":   stats.Mean,
		"m2":     stats.M2,
		"pause":  stats.PauseCounter,
		"resume": stats.ResumeCounter,
	}).Err()
}

func (c *Consumer) publishPause(serviceID, reason string, score float64) {
	if err := c.Repo.SaveAlert(&Alert{
		ServiceID: serviceID,
		Score:     score,
		Reason:    reason,
		Timestamp: time.Now(),
	}); err != nil {
		log.Printf("[policy] failed to save PAUSE alert: %v", err)
	}

	cmd := map[string]interface{}{
		"type":       "PAUSE",
		"service_id": serviceID,
		"reason":     reason,
		"score":      score,
	}
	data, _ := json.Marshal(cmd)
	c.Producer.Publish(c.Topic, serviceID, data)

	log.Printf("[policy] PAUSE published + saved for service=%s", serviceID)
}

func (c *Consumer) publishResume(serviceID string, score float64) {
	if err := c.Repo.SaveAlert(&Alert{
		ServiceID: serviceID,
		Score:     score,
		Timestamp: time.Now(),
	}); err != nil {
		log.Printf("[policy] failed to save RESUME alert: %v", err)
	}

	cmd := map[string]interface{}{
		"type":       "RESUME",
		"service_id": serviceID,
		"score":      score,
	}
	data, _ := json.Marshal(cmd)
	c.Producer.Publish(c.Topic, serviceID, data)

	log.Printf("[policy] RESUME published + saved for service=%s", serviceID)
}
