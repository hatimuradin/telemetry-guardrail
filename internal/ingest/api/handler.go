package api

import (
	"encoding/json"
	"net/http"
	"telemetry/internal/ingest/events"
	"telemetry/internal/platform/bus"

	"github.com/gin-gonic/gin"
	"github.com/segmentio/kafka-go"
)

type Handler struct {
	Producer *bus.Producer
	Repo     events.TelemetryRepo // interface, not *interface
	ApiKey   string
	BusTopic string
}

func NewHandler(p *bus.Producer, r events.TelemetryRepo, key string, b string) *Handler {
	return &Handler{Producer: p, Repo: r, ApiKey: key, BusTopic: b}
}

// ------------------------
// POST /events
// ------------------------
func (h *Handler) PostEvents(c *gin.Context) {
	if c.GetHeader("x-api-key") != h.ApiKey {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid api key"})
		return
	}

	var payloads []map[string]interface{}
	if err := c.BindJSON(&payloads); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	msgs := make([]kafka.Message, 0, len(payloads))

	for _, e := range payloads {
		data, _ := json.Marshal(e)
		serviceID, _ := e["service_id"].(string)

		msgs = append(msgs, kafka.Message{
			Key:   []byte(serviceID),
			Value: data,
		})
	}

	if err := h.Producer.PublishBatch(h.BusTopic, msgs); err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"status": "ok",
		"count":  len(payloads),
	})
}

// ------------------------
// POST /commands/pause
// ------------------------
type PauseRequest struct {
	ServiceID string `json:"service_id"`
	Reason    string `json:"reason"`
}

func (h *Handler) Pause(c *gin.Context) {
	if c.GetHeader("x-api-key") != h.ApiKey {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid api key"})
		return
	}

	var req PauseRequest
	if err := c.BindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if req.ServiceID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "service_id required"})
		return
	}

	cmd := map[string]interface{}{
		"type":       "PAUSE",
		"service_id": req.ServiceID,
		"reason":     req.Reason,
	}

	data, _ := json.Marshal(cmd)

	// key = service_id for ordering
	h.Producer.Publish("control.commands", req.ServiceID, data)

	c.JSON(http.StatusOK, gin.H{"status": "pause command published"})
}

// ------------------------
// POST /commands/resume
// ------------------------
type ResumeRequest struct {
	ServiceID string `json:"service_id"`
}

func (h *Handler) Resume(c *gin.Context) {
	if c.GetHeader("x-api-key") != h.ApiKey {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "invalid api key"})
		return
	}

	var req ResumeRequest
	if err := c.BindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	if req.ServiceID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "service_id required"})
		return
	}

	cmd := map[string]interface{}{
		"type":       "RESUME",
		"service_id": req.ServiceID,
	}

	data, _ := json.Marshal(cmd)

	// key = service_id to ensure ordering: PAUSE and RESUME aren't reordered
	h.Producer.Publish("control.commands", req.ServiceID, data)

	c.JSON(http.StatusOK, gin.H{"status": "resume command published"})
}
